#!/usr/bin/env python3
"""
Real-time Stock Data WebSocket Client using Breeze ICICI API

This script connects to Breeze WebSocket API to get real-time stock data
including Last Traded Price (LTP) for specified stocks like INFTEC.

Based on the authentication pattern from main.py and official Breeze SDK documentation.
"""

import logging
import base64
import time
import signal
import sys
import requests
import threading
import json
from datetime import datetime
from breeze_connect import BreezeConnect
from trading_config import Config
from mysql_client import MySQLClient
from redis_client import RedisClient

# Setup logging with same format as main.py
logging.basicConfig(
    level=getattr(logging, Config.LOG_LEVEL), 
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('stock_data_websocket.log', mode='a')
    ]
)
logger = logging.getLogger(__name__)

class StockDataWebSocket:
    """Real-time stock data WebSocket client using Breeze API"""
    
    def __init__(self):
        self.breeze_client = None
        self.is_running = False
        self.subscribed_stocks = []
        self.db_client = None
        self.redis_client = None
        self.open_trades = {}  # Dict to store open trades by stock_code
        self.stock_token_mapping = {}  # Dict to store stock_code -> token_id mapping
        self.polling_thread = None
        self.polling_interval = 60  # seconds - configurable
        self.setup_signal_handlers()
        self.load_stock_info_mapping()
        
    def load_stock_info_mapping(self):
        """Load stock code to token ID mapping from JSON file"""
        try:
            with open('stockinfo.json', 'r') as f:
                self.stock_token_mapping = json.load(f)
            logger.info(f"✅ Loaded {len(self.stock_token_mapping)} stock mappings from stockinfo.json")
        except Exception as e:
            logger.error(f"Failed to load stock info mapping: {e}")
            self.stock_token_mapping = {}
    
    def setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown"""
        signal.signal(signal.SIGINT, self.signal_handler)
        signal.signal(signal.SIGTERM, self.signal_handler)
    
    def signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.is_running = False
        self.disconnect()
        sys.exit(0)
    
    def initialize_breeze_client(self):
        """Initialize Breeze API client with same pattern as main.py"""
        try:
            if not Config.BREEZE_API_KEY or not Config.BREEZE_SECRET_KEY:
                logger.error("Breeze API credentials not configured. Please set BREEZE_API_KEY and BREEZE_SECRET_KEY")
                return False
            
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
                        return False
                    else:
                        # Test the API connection
                        self.test_api_connection()
                        return True
                        
                except Exception as e:
                    logger.error(f"Exception during session generation: {e}")
                    import traceback
                    logger.error(f"Traceback: {traceback.format_exc()}")
                    return False
            else:
                logger.error("Breeze session token not provided. Please set BREEZE_SESSION_TOKEN")
                return False
                
        except Exception as e:
            logger.error(f"Failed to initialize Breeze client: {e}")
            return False
    
    def initialize_database(self):
        """Initialize database connection"""
        try:
            logger.info("Initializing database connection...")
            self.db_client = MySQLClient()
            logger.info("✅ Database connection established")
            return True
        except Exception as e:
            logger.error(f"Failed to initialize database: {e}")
            return False
    
    def initialize_redis(self):
        """Initialize Redis connection"""
        try:
            logger.info("Initializing Redis connection...")
            self.redis_client = RedisClient()
            logger.info("✅ Redis connection established")
            return True
        except Exception as e:
            logger.error(f"Failed to initialize Redis: {e}")
            return False
    
    def load_open_trades(self):
        """Load open trades from database"""
        try:
            logger.info("Loading open trades from database...")
            query = "SELECT * FROM trades_new WHERE status = 'open'"
            trades = self.db_client.fetch_all(query)
            
            # Clear existing trades
            old_stock_codes = set(self.open_trades.keys())
            self.open_trades.clear()
            
            # Reload from database
            for trade in trades:
                stock_code = trade['stock_code']
                if stock_code not in self.open_trades:
                    self.open_trades[stock_code] = []
                self.open_trades[stock_code].append(trade)
            
            new_stock_codes = set(self.open_trades.keys())
            
            # Log changes for debugging
            if old_stock_codes != new_stock_codes:
                removed_stocks = old_stock_codes - new_stock_codes
                added_stocks = new_stock_codes - old_stock_codes
                if removed_stocks:
                    logger.info(f"❌ Stocks with no open trades: {', '.join(removed_stocks)}")
                if added_stocks:
                    logger.info(f"➕ New stocks with open trades: {', '.join(added_stocks)}")
            
            logger.info(f"✅ Loaded {len(trades)} open trades for {len(self.open_trades)} stocks: {list(self.open_trades.keys())}")
            return list(self.open_trades.keys())
        except Exception as e:
            logger.error(f"Failed to load open trades: {e}")
            return []
    
    def parse_token_from_symbol(self, symbol):
        """Parse token from symbol like '4.1!1594' -> '1594'"""
        try:
            if '!' in symbol:
                return symbol.split('!')[-1]
            return symbol
        except Exception as e:
            logger.error(f"Failed to parse token from symbol {symbol}: {e}")
            return None
    
    
    
    
    def sync_subscriptions(self, new_stock_list):
        """Synchronize WebSocket subscriptions with current open trades"""
        try:
            current_stocks = set([stock['stock_code'] for stock in self.subscribed_stocks])
            new_stocks = set(new_stock_list)
            
            # Subscribe to new stocks
            to_subscribe = new_stocks - current_stocks
            for stock_code in to_subscribe:
                logger.info(f"🔄 Subscribing to new stock: {stock_code}")
                if self.subscribe_to_stock(stock_code):
                    logger.info(f"✅ Successfully subscribed to {stock_code}")
                else:
                    logger.error(f"❌ Failed to subscribe to {stock_code}")
            
            # Unsubscribe from stocks with no open trades
            to_unsubscribe = current_stocks - new_stocks
            for stock_code in to_unsubscribe:
                logger.info(f"🔄 Unsubscribing from closed stock: {stock_code}")
                if self.unsubscribe_from_stock(stock_code):
                    logger.info(f"✅ Successfully unsubscribed from {stock_code}")
                else:
                    logger.error(f"❌ Failed to unsubscribe from {stock_code}")
            
            if to_subscribe or to_unsubscribe:
                logger.info(f"📊 Subscription sync complete. Now monitoring {len(new_stocks)} stocks")
                return True
            return False
            
        except Exception as e:
            logger.error(f"Failed to sync subscriptions: {e}")
            return False
    
    def periodic_database_polling(self):
        """Background thread function for periodic database polling"""
        logger.info(f"🔄 Starting periodic database polling (interval: {self.polling_interval}s)")
        
        while self.is_running:
            try:
                time.sleep(self.polling_interval)
                
                if not self.is_running:  # Check again after sleep
                    break
                
                logger.info("🔍 Polling database for open trades...")
                
                # Store previous state for comparison
                old_stock_codes = set(self.open_trades.keys())
                logger.info(f"📊 Current monitored stocks: {old_stock_codes}")
                
                # Force fresh database transaction to see latest data
                try:
                    if hasattr(self.db_client, 'connection') and self.db_client.connection:
                        # Start a fresh transaction to see latest data
                        cursor = self.db_client.connection.cursor()
                        cursor.execute("COMMIT")  # End any existing transaction
                        cursor.execute("START TRANSACTION")  # Start fresh transaction
                        cursor.close()
                        logger.debug("Started fresh database transaction")
                except Exception as e:
                    logger.warning(f"Database transaction refresh failed: {e}, continuing...")
                
                # Load current open trades (this clears and reloads self.open_trades)
                new_stock_codes = self.load_open_trades()
                new_stock_codes_set = set(new_stock_codes)
                logger.info(f"📊 Database returned stocks: {new_stock_codes_set}")
                
                # Check if there are actual changes
                if old_stock_codes != new_stock_codes_set:
                    logger.info(f"🔄 CHANGE DETECTED! Old={old_stock_codes}, New={new_stock_codes_set}")
                    print(f"🔄 CHANGE DETECTED! Old stocks: {old_stock_codes} -> New stocks: {new_stock_codes_set}")
                    
                    # Sync subscriptions with current open trades
                    if self.sync_subscriptions(new_stock_codes):
                        logger.info("🔄 Subscriptions updated based on database changes")
                        print(f"✅ Now monitoring: {', '.join(new_stock_codes) if new_stock_codes else 'No stocks'}")
                    else:
                        logger.info("📊 Sync attempted but no subscription changes made")
                else:
                    logger.debug(f"📊 No changes detected - still monitoring: {new_stock_codes}")
                
            except Exception as e:
                logger.error(f"Error in periodic database polling: {e}")
                import traceback
                logger.error(f"Traceback: {traceback.format_exc()}")
                # Continue polling even if there's an error
                continue
        
        logger.info("🔄 Periodic database polling stopped")
    
    def test_api_connection(self):
        """Test Breeze API connection"""
        try:
            logger.info("Testing Breeze API connection...")
            # Test with a simple quote request
            result = self.breeze_client.get_quotes(
                stock_code="INFTEC",
                exchange_code="NSE",
                product_type="cash"
            )
            
            if result and result.get('Success'):
                quote = result['Success'][0]
                ltp = quote.get('ltp', 0)
                logger.info(f"✓ API connection test successful! INFTEC LTP: ₹{ltp}")
                return True
            else:
                logger.warning(f"API test returned unexpected response: {result}")
                return False
                
        except Exception as e:
            logger.error(f"API connection test failed: {e}")
            return False
    
    def on_ticks(self, ticks):
        """Callback function to receive real-time tick data and display stock info"""
        try:
            if ticks and isinstance(ticks, dict):
                # Single tick data (most common case)
                self._process_single_tick(ticks)
            elif ticks and isinstance(ticks, list):
                # Multiple tick data
                for tick in ticks:
                    if isinstance(tick, dict):
                        self._process_single_tick(tick)
            else:
                logger.debug(f"Unexpected tick format: {ticks}")
                        
        except Exception as e:
            logger.error(f"Error processing tick data: {e}")
            logger.debug(f"Raw tick data that caused error: {ticks}")
    
    def _process_single_tick(self, tick):
        """Process a single tick and display inline format"""
        try:
            # Extract data from tick
            symbol = tick.get('symbol', '')
            last_price = tick.get('last', tick.get('close', 0))  # Use 'last' or fallback to 'close'
            stock_name = tick.get('stock_name', 'Unknown')
            
            # Parse token from symbol and find stock_code
            token = self.parse_token_from_symbol(symbol)
            stock_code = None
            
            # Find stock_code using reverse lookup in JSON mapping
            for code, token_id in self.stock_token_mapping.items():
                if token_id == token:
                    stock_code = code
                    break
            
            # Get target price and trade data from open trades
            target_price = "N/A"
            matching_trades = []
            if stock_code and stock_code in self.open_trades:
                trades = self.open_trades[stock_code]
                if trades and len(trades) > 0:
                    target_price = f"₹{trades[0]['target_price']:.2f}" if trades[0]['target_price'] else "N/A"
                    matching_trades = trades
            
            # Display in clean inline format - just the 3 required values
            timestamp = datetime.now().strftime('%H:%M:%S')
            print(f"[{timestamp}] {stock_name} | LTP: ₹{last_price} | Target: {target_price}")
            
            # Check target conditions for each matching trade
            for trade in matching_trades:
                action_type = trade.get('action_type', '').lower()
                target_price_value = trade.get('target_price', 0)
                
                # Skip if no valid target price
                if not target_price_value:
                    continue
                
                condition_met = False
                if action_type == 'buy' and last_price >= target_price_value:
                    condition_met = True
                    logger.info(f"🎯 BUY target reached for {stock_code}: LTP ₹{last_price} >= Target ₹{target_price_value}")
                elif action_type == 'sell' and last_price <= target_price_value:
                    condition_met = True
                    logger.info(f"🎯 SELL target reached for {stock_code}: LTP ₹{last_price} <= Target ₹{target_price_value}")
                
                if condition_met:
                    # Helper function to safely convert to float
                    def safe_float(value, default=0.0):
                        if value is None:
                            return default
                        try:
                            return float(value)
                        except (ValueError, TypeError):
                            return default
                    
                    # Prepare recommendation data with all DB fields plus LTP
                    recommendation = {
                        'id': trade.get('id'),
                        'stock_code': trade.get('stock_code'),
                        'buy_price': safe_float(trade.get('buy_price')),
                        'sell_price': safe_float(trade.get('sell_price')),
                        'sltp_price': safe_float(trade.get('sltp_price')),
                        'target_price': safe_float(trade.get('target_price')),
                        'quantity': trade.get('quantity', 0),
                        'status': trade.get('status'),
                        'profit_loss': safe_float(trade.get('profit_loss')),
                        'buy_time': trade.get('buy_time').isoformat() if trade.get('buy_time') else None,
                        'sell_time': trade.get('sell_time').isoformat() if trade.get('sell_time') else None,
                        'action_type': trade.get('action_type'),
                        'exit_price': trade.get('exit_price'),
                        'exit_time': trade.get('exit_time'),
                        'last_traded_price': safe_float(last_price)  # Add LTP to the data
                    }
                    
                    # Push to Redis queue
                    if self.redis_client:
                        try:
                            # Push to 'database_recommendation' queue
                            recommendation_json = json.dumps(recommendation)
                            self.redis_client.redis_client.lpush('database_recommendation', recommendation_json)
                            logger.info(f"📤 Pushed recommendation to 'database_recommendation' queue: {stock_code} ({action_type.upper()})")
                            print(f"📤 Target reached! Sent {stock_code} recommendation to queue")
                            
                            # Update trade status to 'processing' to prevent duplicate recommendations
                            try:
                                trade_id = trade.get('id')
                                if trade_id and self.db_client:
                                    self.db_client.execute_query(
                                        "UPDATE trades_new SET status = 'processing' WHERE id = %s", 
                                        (trade_id,)
                                    )
                                    logger.info(f"✅ Updated trade {trade_id} status to 'processing' to prevent duplicates")
                                    
                                    # Remove from open_trades to stop monitoring
                                    if stock_code in self.open_trades:
                                        self.open_trades[stock_code] = [
                                            t for t in self.open_trades[stock_code] 
                                            if t.get('id') != trade_id
                                        ]
                                        # If no more trades for this stock, remove the stock entirely
                                        if not self.open_trades[stock_code]:
                                            del self.open_trades[stock_code]
                                            logger.info(f"🔄 No more open trades for {stock_code}, removed from monitoring")
                            except Exception as db_e:
                                logger.error(f"Failed to update trade status in database: {db_e}")
                                
                        except Exception as e:
                            logger.error(f"Failed to push recommendation to Redis: {e}")
                    else:
                        logger.error("Redis client not initialized - cannot push recommendation")
            
        except Exception as e:
            logger.error(f"Error processing single tick: {e}")
            logger.debug(f"Tick data: {tick}")
    
    def on_connect(self):
        """Callback for successful WebSocket connection"""
        logger.info("✅ WebSocket connection established successfully!")
        print("✅ Connected to Breeze WebSocket server")
    
    def on_error(self, error):
        """Callback for WebSocket connection errors"""
        logger.error(f"❌ WebSocket error: {error}")
        print(f"❌ WebSocket error: {error}")
    
    def on_close(self):
        """Callback for WebSocket connection close"""
        logger.info("🔌 WebSocket connection closed")
        print("🔌 WebSocket connection closed")
    
    def connect_websocket(self):
        """Connect to Breeze WebSocket server"""
        try:
            logger.info("Connecting to Breeze WebSocket server...")
            
            # Set up callbacks BEFORE connecting
            self.breeze_client.on_ticks = self.on_ticks
            
            # Connect to WebSocket
            self.breeze_client.ws_connect()
            logger.info("WebSocket connection initiated")
            
            # Wait a moment for connection to establish
            time.sleep(3)
            return True
            
        except Exception as e:
            logger.error(f"Failed to connect to WebSocket: {e}")
            return False
    
    def subscribe_to_stock(self, stock_code="INFTEC", exchange_code="NSE", product_type="cash"):
        """Subscribe to real-time data for a specific stock"""
        try:
            logger.info(f"Subscribing to real-time data for {stock_code}...")
            
            # Get token ID from mapping
            token_id = self.stock_token_mapping.get(stock_code)
            if not token_id:
                logger.error(f"Token ID not found for {stock_code}")
                return False
            
            # Format stock token as required by API: "4.1!{token_id}"
            stock_token = f"4.1!{token_id}"
            logger.info(f"Using stock token: {stock_token} for {stock_code}")
            
            # Method 1: Subscribe using stock token (more reliable for real-time data)
            self.breeze_client.subscribe_feeds(stock_token=stock_token)
            
            # Method 2: Also try subscribing using stock details as fallback
            self.breeze_client.subscribe_feeds(
                exchange_code=exchange_code,
                stock_code=stock_code,
                product_type=product_type,
                get_market_depth=False,
                get_exchange_quotes=True
            )
            
            self.subscribed_stocks.append({
                'stock_code': stock_code,
                'exchange_code': exchange_code,
                'product_type': product_type,
                'stock_token': stock_token
            })
            
            logger.info(f"✅ Successfully subscribed to {stock_code} ({stock_token}) on {exchange_code}")
            print(f"✅ Subscribed to {stock_code} real-time data using token {stock_token}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to subscribe to {stock_code}: {e}")
            print(f"❌ Failed to subscribe to {stock_code}: {e}")
            return False
    
    def subscribe_to_multiple_stocks(self, stock_list):
        """Subscribe to real-time data for multiple stocks"""
        successful_subscriptions = []
        failed_subscriptions = []
        
        print(f"📊 Subscribing to {len(stock_list)} stocks...")
        
        for stock in stock_list:
            # Handle both string and dict formats
            if isinstance(stock, str):
                stock_code = stock
                exchange_code = "NSE"
                product_type = "cash"
            elif isinstance(stock, dict):
                stock_code = stock.get('stock_code', stock.get('code', ''))
                exchange_code = stock.get('exchange_code', stock.get('exchange', 'NSE'))
                product_type = stock.get('product_type', stock.get('product', 'cash'))
            else:
                logger.error(f"Invalid stock format: {stock}")
                failed_subscriptions.append(str(stock))
                continue
            
            if self.subscribe_to_stock(stock_code, exchange_code, product_type):
                successful_subscriptions.append(stock_code)
            else:
                failed_subscriptions.append(stock_code)
        
        # Summary
        print(f"\n📈 Subscription Summary:")
        print(f"✅ Successfully subscribed: {len(successful_subscriptions)} stocks")
        if successful_subscriptions:
            print(f"   {', '.join(successful_subscriptions)}")
        
        if failed_subscriptions:
            print(f"❌ Failed subscriptions: {len(failed_subscriptions)} stocks")
            print(f"   {', '.join(failed_subscriptions)}")
        
        return successful_subscriptions, failed_subscriptions
    
    def unsubscribe_from_stock(self, stock_code="INFTEC", exchange_code="NSE", product_type="cash"):
        """Unsubscribe from real-time data for a specific stock"""
        try:
            logger.info(f"Unsubscribing from {stock_code}...")
            
            # Find and remove from subscribed stocks
            self.subscribed_stocks = [
                stock for stock in self.subscribed_stocks 
                if not (stock['stock_code'] == stock_code and stock['exchange_code'] == exchange_code)
            ]
            
            # Note: Breeze SDK doesn't have a direct unsubscribe method with stock details
            # We would need stock tokens for unsubscribe_feeds method
            logger.info(f"✅ Unsubscribed from {stock_code}")
            return True
            
        except Exception as e:
            logger.error(f"Failed to unsubscribe from {stock_code}: {e}")
            return False
    
    def disconnect(self):
        """Disconnect from WebSocket and clean up"""
        try:
            # Stop periodic polling thread
            if self.polling_thread and self.polling_thread.is_alive():
                logger.info("🔄 Stopping periodic database polling...")
                self.is_running = False
                self.polling_thread.join(timeout=5)  # Wait up to 5 seconds
                if self.polling_thread.is_alive():
                    logger.warning("⚠️ Polling thread didn't stop gracefully")
                else:
                    logger.info("✅ Polling thread stopped")
            
            if self.breeze_client:
                logger.info("Disconnecting from WebSocket...")
                # Clean up subscriptions
                for stock in self.subscribed_stocks:
                    logger.info(f"Cleaning up subscription for {stock['stock_code']}")
                
                self.subscribed_stocks.clear()
                logger.info("✅ Disconnected and cleaned up successfully")
                print("✅ Disconnected from WebSocket")
            
            # Close database connection
            if self.db_client:
                self.db_client.close()
                logger.info("✅ Database connection closed")
                
        except Exception as e:
            logger.error(f"Error during disconnect: {e}")
    
    def run(self, stock_list=None):
        """Main method to run the WebSocket client for single or multiple stocks"""
        self.is_running = True
        
        print(f"🚀 Starting Auto-Trading WebSocket Client")
        print(f"📡 WebSocket URL: {Config.WEBSOCKET_URL}")
        print("-" * 60)
        
        # Initialize database
        if not self.initialize_database():
            logger.error("❌ Failed to initialize database")
            print("❌ Failed to initialize database. Check your MySQL configuration.")
            return
        
        # Initialize Redis
        if not self.initialize_redis():
            logger.error("❌ Failed to initialize Redis")
            print("❌ Failed to initialize Redis. Check your Redis configuration.")
            return
        
        # Load open trades from database
        open_stock_codes = self.load_open_trades()
        if not open_stock_codes:
            logger.info("ℹ️ No open trades found in database")
            print("ℹ️ No open trades found. Nothing to monitor.")
            return
        
        # Use open trades as stock list
        stock_list = open_stock_codes
        print(f"📊 Monitoring {len(stock_list)} stocks with open trades: {', '.join(stock_list)}")
        print(f"💰 Total open trades: {sum(len(trades) for trades in self.open_trades.values())}")
        print("-" * 60)
        
        # Initialize Breeze client
        if not self.initialize_breeze_client():
            logger.error("❌ Failed to initialize Breeze client")
            print("❌ Failed to initialize Breeze client. Check your credentials.")
            return
        
        # Connect to WebSocket
        if not self.connect_websocket():
            logger.error("❌ Failed to connect to WebSocket")
            print("❌ Failed to connect to WebSocket")
            return
        
        # Subscribe to stock data (single or multiple)
        if len(stock_list) == 1:
            # Single stock subscription
            stock = stock_list[0]
            if isinstance(stock, str):
                stock_code = stock
            else:
                stock_code = stock.get('stock_code', str(stock))
            
            if not self.subscribe_to_stock(stock_code):
                logger.error(f"❌ Failed to subscribe to {stock_code}")
                print(f"❌ Failed to subscribe to {stock_code}")
                return
            
            print(f"\n🔴 Listening for real-time data for {stock_code}...")
        else:
            # Multiple stocks subscription
            successful, failed = self.subscribe_to_multiple_stocks(stock_list)
            
            if not successful:
                logger.error("❌ Failed to subscribe to any stocks")
                print("❌ Failed to subscribe to any stocks")
                return
            
            print(f"\n🔴 Listening for real-time data for {len(successful)} stocks...")
            if failed:
                print(f"⚠️ Note: {len(failed)} stocks failed to subscribe")
        
        # Start periodic database polling thread
        logger.info(f"🔄 Starting periodic database polling thread (interval: {self.polling_interval}s)")
        self.polling_thread = threading.Thread(target=self.periodic_database_polling, daemon=True)
        self.polling_thread.start()
        print(f"🔄 Database polling started (checking every {self.polling_interval}s for new trades)")
        
        print("Press Ctrl+C to stop")
        print("💡 Tip: If you manually change trades in DB, wait up to 60s for auto-refresh")
        print("-" * 60)
        
        try:
            # Keep the connection alive
            while self.is_running:
                time.sleep(1)
                
        except KeyboardInterrupt:
            logger.info("⌨️ Received keyboard interrupt")
            print("\n⌨️ Stopping...")
        finally:
            self.disconnect()

def main():
    """Main function for auto-trading system"""
    try:
        # Create the WebSocket client
        client = StockDataWebSocket()
        
        # Run the client - it will automatically load open trades from database
        client.run()
        
    except Exception as e:
        logger.error(f"💥 Fatal error: {e}")
        print(f"💥 Fatal error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()