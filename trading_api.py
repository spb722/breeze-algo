#!/usr/bin/env python3
"""
FastAPI Trading Adapter for Breeze ICICI API

Simple FastAPI application providing buy/sell stock trading adapters.
"""

import logging
import time
import random
import hashlib
from datetime import datetime, timedelta
from typing import Optional, Dict, Any
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from breeze_connect import BreezeConnect
from trading_config import Config
import pandas as pd

logging.basicConfig(level=getattr(logging, Config.LOG_LEVEL), format=Config.LOG_FORMAT)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Trading API",
    description="Simple FastAPI adapter for stock trading using Breeze ICICI API",
    version="1.0.0"
)

class OrderRequest(BaseModel):
    stock_code: str = Field(..., description="Stock symbol (e.g., RELIND, TATMOT)")
    quantity: int = Field(default=1, gt=0, description="Number of shares to trade")
    price: float = Field(default=0.0, ge=0, description="Price per share (0 for market order)")
    order_type: str = Field(default="market", description="Order type: market or limit")
    exchange_code: str = Field(default="NSE", description="Exchange code (NSE, BSE, NFO)")
    product_type: str = Field(default="cash", description="Product type (cash, margin, futures)")

class BuyOrderRequest(OrderRequest):
    pass

class SellOrderRequest(OrderRequest):
    pass

class OrderResponse(BaseModel):
    success: bool
    order_id: Optional[str] = None
    message: str
    stock_code: str
    action: str
    timestamp: str
    order_details: Optional[Dict[str, Any]] = None
    error: Optional[str] = None

class MockPriceService:
    """Service to generate realistic mock prices for paper trading"""
    
    def __init__(self):
        self.price_cache = {}  # Cache for last prices
        self.start_time = datetime.now()
    
    def get_base_price(self, stock_code: str) -> float:
        """Get base price for a stock, using config or generating from stock code"""
        if stock_code in Config.MOCK_BASE_PRICES:
            return Config.MOCK_BASE_PRICES[stock_code]
        
        # Generate deterministic base price from stock code hash
        hash_value = int(hashlib.md5(stock_code.encode()).hexdigest()[:8], 16)
        base_price = (hash_value % 5000) + 100  # Price between 100-5100
        return float(base_price)
    
    def generate_realistic_price(self, stock_code: str, order_type: str = "market") -> float:
        """Generate realistic current price with time-based variations"""
        base_price = self.get_base_price(stock_code)
        
        # Time-based variation (market hours effect)
        elapsed_minutes = (datetime.now() - self.start_time).total_seconds() / 60
        time_factor = 1 + (0.001 * elapsed_minutes)  # Slight upward trend over time
        
        # Random walk component
        random.seed(int(datetime.now().timestamp() / 60) + hash(stock_code) % 1000)
        volatility = Config.MOCK_PRICE_VOLATILITY
        random_factor = 1 + random.uniform(-volatility, volatility)
        
        # Calculate current price
        current_price = base_price * time_factor * random_factor
        
        # Add market order slippage
        if order_type == "market":
            slippage = Config.MOCK_SLIPPAGE_PERCENT / 100
            slippage_factor = 1 + random.uniform(-slippage, slippage)
            current_price *= slippage_factor
        
        # Cache the price (simple caching for consistency within short time window)
        cache_key = f"{stock_code}_{int(datetime.now().timestamp() / 10)}"  # 10-second cache
        self.price_cache[cache_key] = current_price
        
        return round(current_price, 2)
    
    def get_cached_price(self, stock_code: str) -> Optional[float]:
        """Get cached price if available"""
        cache_key = f"{stock_code}_{int(datetime.now().timestamp() / 10)}"
        return self.price_cache.get(cache_key)

class TradingService:
    def __init__(self):
        self.breeze_client = None
        self.mock_price_service = MockPriceService()
        self.initialize_breeze_client()
    
    def initialize_breeze_client(self):
        """Initialize Breeze API client"""
        try:
            # Check if paper trading mode is enabled
            if Config.PAPER_TRADING_MODE:
                logger.info("📄 Paper Trading Mode enabled. All orders will be simulated.")
                return
            
            if not Config.BREEZE_API_KEY or not Config.BREEZE_SECRET_KEY:
                logger.warning("Breeze API credentials not configured. Order execution will be simulated.")
                return
            
            logger.info(f"Initializing Breeze client with API key: {Config.BREEZE_API_KEY[:10]}...")
            self.breeze_client = BreezeConnect(api_key=Config.BREEZE_API_KEY)
            
            # Generate session if session token is available
            if Config.BREEZE_SESSION_TOKEN:
                logger.info("Attempting to generate Breeze session...")
                try:
                    session_response = self.breeze_client.generate_session(
                        api_secret=Config.BREEZE_SECRET_KEY,
                        session_token=Config.BREEZE_SESSION_TOKEN
                    )
                    
                    # Check if session was actually created
                    session_established = False
                    if session_response and session_response.get('Success'):
                        session_established = True
                        logger.info("Breeze API session initialized successfully")
                    elif hasattr(self.breeze_client, 'session_key') and self.breeze_client.session_key:
                        session_established = True
                        logger.info("Breeze API session initialized successfully (session key present)")
                    
                    if not session_established:
                        logger.error(f"Failed to initialize Breeze session: {session_response}")
                        logger.error("Please check your BREEZE_SESSION_TOKEN - it may be expired or invalid")
                        self.breeze_client = None
                    else:
                        # Test the API connection
                        self.test_api_connection()
                        
                except Exception as e:
                    logger.error(f"Exception during session generation: {e}")
                    import traceback
                    logger.error(f"Traceback: {traceback.format_exc()}")
                    self.breeze_client = None
            else:
                logger.warning("Breeze session token not provided. Manual authentication required.")
                
        except Exception as e:
            logger.error(f"Failed to initialize Breeze client: {e}")
            self.breeze_client = None
    
    def test_api_connection(self):
        """Test Breeze API connection with historical data"""
        try:
            logger.info("Testing Breeze API connection with historical data...")
            today = datetime.now().strftime('%Y-%m-%dT%H:%M:%S.000Z')
            yesterday = (datetime.now() - timedelta(days=3000)).strftime('%Y-%m-%dT%H:%M:%S.000Z')
            
            # Get data for TATMOT
            data = self.breeze_client.get_historical_data_v2(
                interval="1day",
                from_date=yesterday,
                to_date=today,
                stock_code="TATMOT",
                exchange_code="NSE",
                product_type="cash"
            )
            
            if data and 'Success' in data:
                df = pd.DataFrame(data['Success'])
                logger.info("✓ Breeze API connection test successful!")
                logger.info(f"Retrieved {len(df)} historical data points for TATMOT")
            else:
                logger.warning(f"API test returned unexpected response: {data}")
                
        except Exception as e:
            logger.error(f"Breeze API connection test failed: {e}")
    
    def _execute_mock_order(self, order_request: OrderRequest, action: str, timestamp: str) -> OrderResponse:
        """Execute a realistic mock order for paper trading"""
        stock_code = order_request.stock_code
        
        # Add realistic execution delay
        delay = random.uniform(Config.MOCK_ORDER_DELAY_MIN, Config.MOCK_ORDER_DELAY_MAX)
        time.sleep(delay)
        
        # Generate realistic order ID
        order_id = f"ORD{datetime.now().strftime('%Y%m%d%H%M%S')}{random.randint(100, 999)}"
        
        # Get realistic execution price
        if order_request.price > 0:  # Limit order
            executed_price = order_request.price
            price_info = f"at limit price ₹{executed_price}"
        else:  # Market order
            executed_price = self.mock_price_service.generate_realistic_price(
                stock_code, order_request.order_type
            )
            price_info = f"at market price ₹{executed_price}"
        
        # Create realistic order details
        mock_order_details = {
            "paper_trading": True,
            "order_id": order_id,
            "stock_code": stock_code,
            "action": action,
            "quantity": order_request.quantity,
            "order_type": order_request.order_type,
            "executed_price": executed_price,
            "exchange": order_request.exchange_code,
            "product": order_request.product_type,
            "execution_time": timestamp,
            "status": "COMPLETE",
            "execution_delay_seconds": round(delay, 2)
        }
        
        success_message = f"{action.title()} order executed successfully for {order_request.quantity} shares of {stock_code} {price_info}"
        
        logger.info(f"📄 MOCK ORDER: {success_message}")
        logger.info(f"📄 Order ID: {order_id} | Delay: {delay:.2f}s | Price: ₹{executed_price}")
        
        return OrderResponse(
            success=True,
            order_id=order_id,
            message=success_message,
            stock_code=stock_code,
            action=action,
            timestamp=timestamp,
            order_details=mock_order_details
        )
    
    def execute_order(self, order_request: OrderRequest, action: str) -> OrderResponse:
        try:
            stock_code = order_request.stock_code
            timestamp = datetime.now().isoformat()
            
            if not self.breeze_client:
                return self._execute_mock_order(order_request, action, timestamp)
            
            logger.info(f"Executing {action.upper()} order for {stock_code}")
            
            order_response = self.breeze_client.place_order(
                stock_code=stock_code,
                exchange_code=order_request.exchange_code,
                product=order_request.product_type,
                action=action,
                order_type=order_request.order_type,
                quantity=str(order_request.quantity),
                price=str(order_request.price),
                validity="day",
                disclosed_quantity="0"
            )
            
            if order_response.get('Status') == 200 and order_response.get('Success'):
                success_data = order_response['Success']
                order_id = success_data.get('order_id', 'Unknown')
                message = success_data.get('message', 'Order placed successfully')
                
                logger.info(f"✅ {action.title()} order successful for {stock_code}: {message}")
                return OrderResponse(
                    success=True,
                    order_id=order_id,
                    message=message,
                    stock_code=stock_code,
                    action=action,
                    timestamp=timestamp,
                    order_details=order_response
                )
            else:
                status = order_response.get('Status', 'Unknown')
                error_msg = order_response.get('Error', 'Unknown error')
                error_message = f"Status {status}: {error_msg}"
                
                logger.error(f"❌ Failed to place {action} order for {stock_code}: {error_message}")
                return OrderResponse(
                    success=False,
                    message=f"Order failed: {error_message}",
                    stock_code=stock_code,
                    action=action,
                    timestamp=timestamp,
                    error=error_message,
                    order_details=order_response
                )
                
        except Exception as e:
            logger.error(f"❌ Exception during {action} order execution: {e}")
            return OrderResponse(
                success=False,
                message=f"Order execution failed: {str(e)}",
                stock_code=order_request.stock_code,
                action=action,
                timestamp=datetime.now().isoformat(),
                error=str(e)
            )

trading_service = TradingService()

@app.get("/")
async def root():
    return {
        "message": "Trading API is running",
        "version": "1.0.0",
        "endpoints": {
            "buy": "POST /buy",
            "sell": "POST /sell"
        }
    }

@app.post("/buy", response_model=OrderResponse)
async def buy_stock(order_request: BuyOrderRequest):
    try:
        logger.info(f"📈 Buy order request received for {order_request.stock_code}")
        result = trading_service.execute_order(order_request, "buy")
        
        if not result.success:
            raise HTTPException(status_code=400, detail=result.message)
        
        return result
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Unexpected error in buy endpoint: {e}")
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")

@app.post("/sell", response_model=OrderResponse)
async def sell_stock(order_request: SellOrderRequest):
    try:
        logger.info(f"📉 Sell order request received for {order_request.stock_code}")
        result = trading_service.execute_order(order_request, "sell")
        
        if not result.success:
            raise HTTPException(status_code=400, detail=result.message)
        
        return result
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Unexpected error in sell endpoint: {e}")
        raise HTTPException(status_code=500, detail=f"Internal server error: {str(e)}")

@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "timestamp": datetime.now().isoformat(),
        "breeze_client_initialized": trading_service.breeze_client is not None,
        "paper_trading_mode": Config.PAPER_TRADING_MODE
    }

@app.get("/price/{stock_code}")
async def get_current_price(stock_code: str):
    """Get current price for a stock (paper trading or live)"""
    try:
        stock_code = stock_code.upper()
        
        if Config.PAPER_TRADING_MODE:
            # Paper trading mode - use mock prices
            current_price = trading_service.mock_price_service.generate_realistic_price(stock_code)
            base_price = trading_service.mock_price_service.get_base_price(stock_code)
            
            # Calculate price change
            price_change = current_price - base_price
            price_change_percent = (price_change / base_price) * 100
            
            return {
                "stock_code": stock_code,
                "current_price": current_price,
                "base_price": base_price,
                "change": round(price_change, 2),
                "change_percent": round(price_change_percent, 2),
                "timestamp": datetime.now().isoformat(),
                "paper_trading": True
            }
        else:
            # Live trading mode - fetch real price using Breeze API
            if not trading_service.breeze_client:
                raise HTTPException(
                    status_code=503,
                    detail="Breeze API client not initialized. Check API credentials."
                )
            
            # Get quotes using Breeze API
            try:
                quote_response = trading_service.breeze_client.get_quotes(
                    stock_code=stock_code,
                    exchange_code="NSE",
                    expiry_date="",
                    product_type="cash",
                    right="others",
                    strike_price=""
                )
                
                if quote_response.get('Status') == 200 and quote_response.get('Success'):
                    quote_data = quote_response['Success']
                    
                    # Handle case where Success contains a list of quotes
                    if isinstance(quote_data, list) and len(quote_data) > 0:
                        quote_data = quote_data[0]  # Take the first quote
                    
                    # Extract price data safely
                    current_price = float(quote_data.get('ltp', 0))  # Last Traded Price
                    open_price = float(quote_data.get('open', current_price))
                    high_price = float(quote_data.get('high', current_price))
                    low_price = float(quote_data.get('low', current_price))
                    volume = int(quote_data.get('total_quantity_traded', 0))
                    
                    # Calculate price change from open
                    price_change = current_price - open_price
                    price_change_percent = (price_change / open_price) * 100 if open_price > 0 else 0
                    
                    return {
                        "stock_code": stock_code,
                        "current_price": current_price,
                        "open_price": open_price,
                        "high_price": high_price,
                        "low_price": low_price,
                        "volume": volume,
                        "change": round(price_change, 2),
                        "change_percent": round(price_change_percent, 2),
                        "timestamp": datetime.now().isoformat(),
                        "paper_trading": False
                    }
                else:
                    error_msg = quote_response.get('Error', 'Unknown error fetching quote')
                    raise HTTPException(
                        status_code=400,
                        detail=f"Failed to fetch price: {error_msg}"
                    )
                    
            except Exception as api_error:
                logger.error(f"Breeze API error fetching price for {stock_code}: {api_error}")
                raise HTTPException(
                    status_code=503,
                    detail=f"Error fetching live price: {str(api_error)}"
                )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Error getting price for {stock_code}: {e}")
        raise HTTPException(status_code=500, detail=f"Error getting price: {str(e)}")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8002)