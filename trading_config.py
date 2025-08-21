import os
from dotenv import load_dotenv

load_dotenv()

class Config:
    # WebSocket Configuration
    WEBSOCKET_URL = "https://livefeeds.icicidirect.com"
    SESSION_TOKEN = os.getenv('SESSION_TOKEN', 'VzI0NjU0MjE6Njg5Nzg1NzY=')
    RECOMMENDATION_TYPE = os.getenv('RECOMMENDATION_TYPE', 'Equity')
    
    # Redis Configuration
    REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
    REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
    REDIS_DB = int(os.getenv('REDIS_DB', 0))
    REDIS_PASSWORD = os.getenv('REDIS_PASSWORD', None)
    
    # Redis Queue Names
    TRADING_RECOMMENDATIONS_QUEUE = 'trading_recommendations'
    FAILED_ORDERS_QUEUE = 'failed_orders'
    COMPLETED_ORDERS_QUEUE = 'completed_orders'
    AVOIDED_RECOMMENDATIONS_QUEUE = 'avoided_recommendations'
    
    # Breeze API Configuration
    BREEZE_API_KEY = os.getenv('BREEZE_API_KEY', '')
    BREEZE_SECRET_KEY = os.getenv('BREEZE_SECRET_KEY', '')
    BREEZE_SESSION_TOKEN = os.getenv('BREEZE_SESSION_TOKEN', '')
    
    # Trading Configuration
    DEFAULT_QUANTITY = int(os.getenv('DEFAULT_QUANTITY', 1))
    DEFAULT_EXCHANGE = os.getenv('DEFAULT_EXCHANGE', 'NSE')
    ORDER_TIMEOUT = int(os.getenv('ORDER_TIMEOUT', 30))  # seconds
    MAX_RETRIES = int(os.getenv('MAX_RETRIES', 3))
    
    # Order State Tracking Configuration
    ORDER_STATE_TTL = int(os.getenv('ORDER_STATE_TTL', 86400))  # 24 hours in seconds
    ORDER_STATES_PREFIX = 'order_states'
    
    # Logging Configuration
    LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
    LOG_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'

    # MySQL Configuration
    MYSQL_HOST = os.getenv('MYSQL_HOST', 'localhost')
    MYSQL_USER = os.getenv('MYSQL_USER', 'root')
    MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD', '')
    MYSQL_DATABASE = os.getenv('MYSQL_DATABASE', 'trading_bot')
    MYSQL_PORT = int(os.getenv('MYSQL_PORT', 3306))

    # Paper Trading Configuration
    PAPER_TRADING_MODE = os.getenv('PAPER_TRADING_MODE', 'true').lower() == 'true'
    
    # Mock base prices for paper trading (used as price seeds)
    MOCK_BASE_PRICES = {
        'INFTEC': 1500.0,
        'TATMOT': 850.0,
        'INDOIL': 420.0,
        'RELIND': 2800.0,
        'TCS': 3200.0,
        'HDFCBANK': 1700.0,
        'ICICIBANK': 1200.0,
        'SBIN': 750.0,
        'ITC': 450.0,
        'HINDUNILVR': 2400.0,
        'MARUTI': 10500.0,
        'BAJFINANCE': 6500.0,
        'BHARTIARTL': 1000.0,
        'ASIANPAINT': 3100.0,
        'LT': 3500.0,
        'AXISBANK': 1100.0,
        'KOTAKBANK': 1800.0,
        'TITAN': 3000.0,
        'NESTLEIND': 2200.0,
        'WIPRO': 400.0
    }
    
    # Paper trading execution settings  
    MOCK_ORDER_DELAY_MIN = float(os.getenv('MOCK_ORDER_DELAY_MIN', '0.5'))  # seconds
    MOCK_ORDER_DELAY_MAX = float(os.getenv('MOCK_ORDER_DELAY_MAX', '2.0'))  # seconds
    MOCK_PRICE_VOLATILITY = float(os.getenv('MOCK_PRICE_VOLATILITY', '0.02'))  # 2% volatility
    MOCK_SLIPPAGE_PERCENT = float(os.getenv('MOCK_SLIPPAGE_PERCENT', '0.1'))  # 0.1% slippage

    # External API Configuration
    EXTERNAL_API_URL = os.getenv('EXTERNAL_API_URL', 'http://localhost:5678/webhook/1b39a869-6e5a-41eb-b196-7d5190a90b26')
    EXTERNAL_API_TIMEOUT = int(os.getenv('EXTERNAL_API_TIMEOUT', '10'))  # seconds
    EXTERNAL_API_RETRY_COUNT = int(os.getenv('EXTERNAL_API_RETRY_COUNT', '3'))
    EXTERNAL_API_ENABLED = os.getenv('EXTERNAL_API_ENABLED', 'true').lower() == 'true'