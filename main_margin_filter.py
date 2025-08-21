import base64
import socketio
import time
import logging
import re
import os
from datetime import datetime
from redis_client import RedisClient
from trading_config import Config

# --- Configuration ---
# Setup logging with enhanced format and file logging
logging.basicConfig(
    level=getattr(logging, Config.LOG_LEVEL), 
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('trading_bot_margin_filter.log', mode='a')
    ]
)
logger = logging.getLogger(__name__)

# Initialize Redis client
redis_client = RedisClient()

# IMPORTANT: Replace this with the SessionToken from the CustomerDetails API response
YOUR_SESSION_TOKEN_FROM_CUSTOMER_DETAILS_API = Config.SESSION_TOKEN

RECOMMENDATION_TYPE = Config.RECOMMENDATION_TYPE  # Choose "F&O" or "Equity"

# --- Margin Filter Configuration ---
MARGIN_PRODUCT_TYPE = 'Margin'  # Only this product type goes to main queue
TELEGRAM_ENABLED = False  # Set to True when ready to integrate real Telegram

# --- Telegram Configuration (for future use) ---
TELEGRAM_BOT_TOKEN = os.getenv('TELEGRAM_BOT_TOKEN', '')
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID', '')

# --- End Configuration ---

# 1. Derive User ID and WebSocket Session Token
try:
    decoded_session_key = base64.b64decode(YOUR_SESSION_TOKEN_FROM_CUSTOMER_DETAILS_API.encode('ascii')).decode('ascii')
    user_id, ws_session_token = decoded_session_key.split(":")
except Exception as e:
    print(f"Error decoding or splitting the session token: {e}")
    print("Please ensure YOUR_SESSION_TOKEN_FROM_CUSTOMER_DETAILS_API is correctly set from the CustomerDetails API response.")
    exit()

# Python Socket IO Client
sio = socketio.Client(logger=True, engineio_logger=True)

# Authentication details for WebSocket
auth = {"user": user_id, "token": ws_session_token}

# Define the script code based on recommendation type
if RECOMMENDATION_TYPE.upper() == "F&O":
    script_subscription_code = ["one_click_fno"] #
    print("Subscribing to F&O recommendations (Oneclick Strategy)...")
elif RECOMMENDATION_TYPE.upper() == "EQUITY":
    script_subscription_code = ["i_click_2_gain"] #
    print("Subscribing to Equity recommendations (iclick_2_gain)...")
else:
    print("Invalid RECOMMENDATION_TYPE. Please choose 'F&O' or 'Equity'.")
    exit()


# Parsing logic for F&O recommendations (Oneclick Strategy)
def parse_fno_recommendation(data):
    if data and isinstance(data, list) and len(data) > 0 and isinstance(data[0], str) and "!" not in data[0] and len(data) == 28: #
        strategy_dict = {
            'strategy_date': data[0],
            'modification_date': data[1],
            'portfolio_id': data[2],
            'call_action': data[3], #
            'portfolio_name': data[4], #
            'exchange_code': data[5], #
            'product_type': data[6], #
            # 'INDEX/STOCK': data[7], (Commented out as per source)
            'underlying': data[8], #
            'expiry_date': data[9], #
            # 'OCR_EXER_TYP': data[10], (Commented out as per source)
            'option_type': data[11], #
            'strike_price': data[12], #
            'action': data[13], #
            'recommended_price_from': data[14], #
            'recommended_price_to': data[15], #
            'minimum_lot_quantity': data[16], #
            'last_traded_price': data[17], #
            'best_bid_price': data[18], #
            'best_offer_price': data[19], #
            'last_traded_quantity': data[20], #
            'target_price': data[21], #
            'expected_profit_per_lot': data[22], #
            'stop_loss_price': data[23], #
            'expected_loss_per_lot': data[24], #
            'total_margin': data[25], #
            'leg_no': data[26], #
            'status': data[27] #
        }
        return strategy_dict #
    return None

# Parsing logic for Equity recommendations (iclick_2_gain)
def parse_equity_recommendation(data):
    if data and isinstance(data, list) and len(data) > 0 and isinstance(data[0], str) and "!" not in data[0] and len(data) == 19: #
        iclick_data = {
            'stock_name': data[0], #
            'stock_code': data[1], #
            'action_type': data[2], #
            'expiry_date': data[3], #
            'strike_price': data[4], #
            'option_type': data[5], #
            'stock_description': data[6], #
            'recommended_price_and_date': data[7], #
            'recommended_price_from': data[8], #
            'recommended_price_to': data[9], #
            'recommended_date': data[10], #
            'target_price': data[11], #
            'sltp_price': data[12], #
            'part_profit_percentage': data[13], #
            'profit_price': data[14], #
            'exit_price': data[15], #
            'recommended_update': data[16], #
            'iclick_status': data[17], #
            'subscription_type': data[18] #
        }
        return iclick_data #
    return None

def is_margin_call(recommendation):
    """
    Check if the recommendation is a margin call
    For Equity: Check 'stock_description' field
    For F&O: Check 'product_type' field
    """
    if RECOMMENDATION_TYPE.upper() == "EQUITY":
        product_type = recommendation.get('stock_description', '').strip()
    elif RECOMMENDATION_TYPE.upper() == "F&O":
        product_type = recommendation.get('product_type', '').strip()
    else:
        return False
    
    return product_type == MARGIN_PRODUCT_TYPE

def get_product_type(recommendation):
    """
    Get the product type from recommendation
    """
    if RECOMMENDATION_TYPE.upper() == "EQUITY":
        return recommendation.get('stock_description', 'Unknown').strip()
    elif RECOMMENDATION_TYPE.upper() == "F&O":
        return recommendation.get('product_type', 'Unknown').strip()
    else:
        return 'Unknown'

@sio.event
def connect():
    logger.info("Connection established successfully with WebSocket server.")
    sio.emit('join', script_subscription_code)
    logger.info(f"Subscribed to: {script_subscription_code}")

@sio.event
def connect_error(data):
    logger.error("Connection failed!")
    if data:
        logger.error(f"Error details: {data}")

@sio.event
def disconnect():
    logger.info("Disconnected from WebSocket server.")

# CallBack function to receive feeds
@sio.on('stock') # As per the F&O and Equity stream examples
def on_recommendation(data):
    logger.info(f"Received raw data: {data}")
    print("\nReceived raw data:", data)
    
    parsed_recommendation = None
    if RECOMMENDATION_TYPE.upper() == "F&O":
        parsed_recommendation = parse_fno_recommendation(data)
    elif RECOMMENDATION_TYPE.upper() == "EQUITY":
        parsed_recommendation = parse_equity_recommendation(data)

    if parsed_recommendation:
        stock_code = parsed_recommendation.get('stock_code' if RECOMMENDATION_TYPE.upper() == "EQUITY" else 'underlying', 'Unknown')
        product_type = get_product_type(parsed_recommendation)
        
        logger.info(f"📊 Parsed {RECOMMENDATION_TYPE} Recommendation:")
        for key, value in parsed_recommendation.items():
            logger.info(f"  {key}: {value}")
        
        # Simple margin filter logic
        if is_margin_call(parsed_recommendation):
            # ✅ Push to main recommendation queue (for trading)
            try:
                success = redis_client.push_recommendation(parsed_recommendation)
                if success:
                    action = parsed_recommendation.get('action_type' if RECOMMENDATION_TYPE.upper() == "EQUITY" else 'action', 'unknown').upper()
                    logger.info(f"✅ MARGIN CALL - QUEUED for trading: {stock_code} ({product_type}) - {action}")
                    print(f"✅ MARGIN CALL QUEUED: {stock_code} - {product_type} - {action}")
                else:
                    logger.error(f"❌ Failed to queue margin call: {stock_code}")
            except Exception as e:
                logger.error(f"❌ Error pushing margin call to Redis queue: {e}")
        else:
            # ⚠️ Push to avoided recommendation queue (not margin)
            reason = f"NON_MARGIN_CALL - Product Type: {product_type}"
            try:
                redis_client.push_avoided_recommendation(parsed_recommendation, reason)
                logger.info(f"⚠️ NON-MARGIN - AVOIDED: {stock_code} ({product_type})")
                print(f"⚠️ NON-MARGIN AVOIDED: {stock_code} - {product_type}")
            except Exception as e:
                logger.error(f"❌ Error pushing to avoided queue: {e}")
            
        # Keep original debug logging
        print(f"Debug - parsed reco: {parsed_recommendation}")
        print(f"Debug - is margin call: {is_margin_call(parsed_recommendation)}")
        print(f"Debug - product type: {product_type}")
        
    else:
        logger.warning("❌ Failed to parse recommendation or unsupported format")

# Connect to WebSocket Server
try:
    sio.connect(Config.WEBSOCKET_URL,
                headers={"User-Agent": "python-socketio[client]/socket"},
                auth=auth,
                transports="websocket",
                wait_timeout=10) # Increased wait_timeout
    sio.wait()
except socketio.exceptions.ConnectionError as e:
    logger.error(f"Socket.IO ConnectionError: {e}")
except Exception as e:
    logger.error(f"An unexpected error occurred: {e}")
finally:
    if sio.connected:
        sio.emit("leave", script_subscription_code)
        sio.disconnect()
    
    # Close Redis connection
    redis_client.close()
    logger.info("Application shutdown complete")