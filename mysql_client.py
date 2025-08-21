
import mysql.connector
import logging
from trading_config import Config

logger = logging.getLogger(__name__)

class MySQLClient:
    def __init__(self):
        self.connection = None
        self.connect()

    def connect(self):
        """Establish MySQL connection"""
        try:
            self.connection = mysql.connector.connect(
                host=Config.MYSQL_HOST,
                user=Config.MYSQL_USER,
                password=Config.MYSQL_PASSWORD,
                database=Config.MYSQL_DATABASE,
                port=Config.MYSQL_PORT
            )
            logger.info("Successfully connected to MySQL")
        except mysql.connector.Error as e:
            logger.error(f"Failed to connect to MySQL: {e}")
            raise

    def execute_query(self, query, params=None):
        """Execute a SQL query"""
        try:
            cursor = self.connection.cursor()
            cursor.execute(query, params)
            self.connection.commit()
            cursor.close()
            return True
        except mysql.connector.Error as e:
            logger.error(f"Failed to execute query: {e}")
            self.connection.rollback()
            return False

    def fetch_one(self, query, params=None):
        """Fetch a single record"""
        try:
            cursor = self.connection.cursor(dictionary=True)
            cursor.execute(query, params)
            record = cursor.fetchone()
            cursor.close()
            return record
        except mysql.connector.Error as e:
            logger.error(f"Failed to fetch record: {e}")
            return None

    def fetch_all(self, query, params=None):
        """Fetch all records"""
        try:
            cursor = self.connection.cursor(dictionary=True)
            cursor.execute(query, params)
            records = cursor.fetchall()
            cursor.close()
            return records
        except mysql.connector.Error as e:
            logger.error(f"Failed to fetch records: {e}")
            return []

    def close(self):
        """Close MySQL connection"""
        if self.connection and self.connection.is_connected():
            self.connection.close()
            logger.info("MySQL connection closed")
