# 🤖 Auto-Trading System Guide

## 📋 System Overview

This system automatically monitors your open trades and executes buy/sell orders when target or stop-loss prices are reached. It dynamically adapts to new trades added to the database without requiring restarts.

---

## 🏗️ System Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   MySQL DB      │    │  WebSocket       │    │  Breeze API     │
│  (trades_new)   │◄──►│  Auto-Trading    │◄──►│  (Live Prices)  │
│                 │    │  System          │    │                 │
└─────────────────┘    └──────────────────┘    └─────────────────┘
         ▲                        │
         │                        ▼
         │              ┌─────────────────┐
         └──────────────│ Order Execution │
                        │ & P&L Updates   │
                        └─────────────────┘
```

---

## 🔄 System Flow with Example

### **Initial Setup**

#### Database State:
```sql
-- trades_new table
| id | stock_code | buy_price | target_price | sltp_price | order_type | status |
|----|------------|-----------|--------------|-------------|------------|--------|
| 1  | INFTEC     | 1500.00   | 1600.00      | 1450.00     | LONG       | open   |
```

#### System Startup:
```
🚀 Starting Auto-Trading WebSocket Client
📊 Monitoring 1 stocks with open trades: INFTEC
💰 Total open trades: 1
✅ Subscribed to INFTEC real-time data
🔄 Database polling started (checking every 60s for new trades)
```

---

### **Code Flow Walkthrough**

#### 1. **Database Loading** (`load_open_trades()`)
```python
def load_open_trades(self):
    query = "SELECT * FROM trades_new WHERE status = 'open'"
    trades = self.db_client.fetch_all(query)
    
    self.open_trades.clear()
    for trade in trades:
        stock_code = trade['stock_code']  # 'INFTEC'
        if stock_code not in self.open_trades:
            self.open_trades[stock_code] = []
        self.open_trades[stock_code].append(trade)
    
    # Result: self.open_trades = {'INFTEC': [trade_record]}
    return list(self.open_trades.keys())  # ['INFTEC']
```

#### 2. **WebSocket Subscription** (`subscribe_to_stock()`)
```python
def subscribe_to_stock(self, stock_code="INFTEC"):
    self.breeze_client.subscribe_feeds(
        exchange_code="NSE",
        stock_code=stock_code,  # 'INFTEC'
        product_type="cash"
    )
    # Now receiving real-time ticks for INFTEC
```

---

### **Real-Time Price Monitoring**

#### **Tick Data Received:**
```json
{
  "symbol": "4.1!1594",
  "last": 1555.5,
  "stock_name": "INFOSYS LTD",
  "change": -1.2
}
```

#### **Price Processing** (`on_ticks()`)
```python
def on_ticks(self, ticks):
    for tick in ticks:
        # Parse token from symbol
        symbol = tick.get('symbol', '')  # "4.1!1594"
        token = self.parse_token_from_symbol(symbol)  # "1594"
        
        # Map token to stock_code
        token_to_stock_mapping = {'1594': 'INFTEC'}
        stock_code = token_to_stock_mapping.get(token)  # 'INFTEC'
        
        # Get current price
        ltp = tick.get('last', 0)  # 1555.5
        
        # Check if this stock has open trades
        if stock_code and stock_code in self.open_trades:
            self.check_price_conditions(stock_code, ltp)
```

#### **Price Condition Checking** (`check_price_conditions()`)
```python
def check_price_conditions(self, stock_code, current_price):
    # stock_code = 'INFTEC', current_price = 1555.5
    
    for trade in self.open_trades[stock_code]:
        order_type = trade['order_type']      # 'LONG'
        target_price = trade['target_price']  # 1600.0
        sltp_price = trade['sltp_price']      # 1450.0
        
        if order_type == 'LONG':
            # Check if target reached: 1555.5 >= 1600.0? No
            if current_price >= target_price:
                self.execute_trade(trade, "SELL", current_price, "TARGET")
            
            # Check if stop-loss hit: 1555.5 <= 1450.0? No
            elif current_price <= sltp_price:
                self.execute_trade(trade, "SELL", current_price, "STOP_LOSS")
```

---

### **Scenario Examples**

#### **📈 Scenario 1: Target Hit**
```
Current Price: ₹1610 (INFTEC goes up!)

✅ Condition Met: 1610 >= 1600 (Target)
🎯 TARGET triggered for INFTEC - Current: ₹1610
🚀 Simulating SELL order for INFTEC at ₹1610
📤 Dummy order executed: {'action': 'SELL', 'price': 1610, ...}
💰 P&L Calculation: (1610 - 1500) * 1 = ₹110 profit
✅ Updated trade 1 - P&L: ₹110.00
📊 Trade closed in database
```

#### **📉 Scenario 2: Stop-Loss Hit**
```
Current Price: ₹1440 (INFTEC drops!)

❌ Condition Met: 1440 <= 1450 (Stop-Loss)
🛑 STOP_LOSS triggered for INFTEC - Current: ₹1440
🚀 Simulating SELL order for INFTEC at ₹1440
📤 Dummy order executed: {'action': 'SELL', 'price': 1440, ...}
💰 P&L Calculation: (1440 - 1500) * 1 = ₹-60 loss
✅ Updated trade 1 - P&L: ₹-60.00
📊 Trade closed in database
```

---

### **🔄 Dynamic Database Polling**

#### **New Trade Added (60 seconds later):**
```sql
-- New trade added to database
| id | stock_code | buy_price | target_price | sltp_price | order_type | status |
|----|------------|-----------|--------------|-------------|------------|--------|
| 1  | INFTEC     | 1500.00   | 1600.00      | 1450.00     | LONG       | open   |
| 2  | INDOIL     | 420.00    | 450.00       | 400.00      | LONG       | open   |
```

#### **System Response:**
```python
def periodic_database_polling(self):
    # Every 60 seconds...
    new_stock_codes = self.load_open_trades()  # ['INFTEC', 'INDOIL']
    
    def sync_subscriptions(self, new_stock_list):
        current_stocks = {'INFTEC'}           # Currently subscribed
        new_stocks = {'INFTEC', 'INDOIL'}     # Should be subscribed
        
        to_subscribe = new_stocks - current_stocks  # {'INDOIL'}
        to_unsubscribe = current_stocks - new_stocks  # {}
        
        # Subscribe to INDOIL
        for stock_code in to_subscribe:
            self.subscribe_to_stock(stock_code)  # Subscribe to INDOIL
```

#### **Console Output:**
```
🔍 Polling database for open trades...
✅ Loaded 2 open trades for 2 stocks
🔄 Subscribing to new stock: INDOIL
✅ Successfully subscribed to INDOIL
📊 Subscription sync complete. Now monitoring 2 stocks
🔄 Subscriptions updated based on database changes
```

---

## 🎯 Order Type Logic

### **LONG Orders** (Buy Low, Sell High)
```python
if order_type == 'LONG':
    # Target: Sell when price goes UP
    if current_price >= target_price:
        action = "SELL"  # Take profit
    
    # Stop-Loss: Sell when price goes DOWN
    elif current_price <= sltp_price:
        action = "SELL"  # Cut losses
```

### **SHORT Orders** (Sell High, Buy Low)
```python
if order_type == 'SHORT':
    # Target: Buy when price goes DOWN  
    if current_price <= target_price:
        action = "BUY"   # Take profit
    
    # Stop-Loss: Buy when price goes UP
    elif current_price >= sltp_price:
        action = "BUY"   # Cut losses
```

---

## 💾 Database Updates

### **P&L Calculation:**
```python
def update_trade_status(self, trade, sell_price):
    if trade['order_type'] == 'LONG':
        # Profit = Sell High - Buy Low
        profit_loss = (sell_price - trade['buy_price']) * trade['quantity']
    else:  # SHORT
        # Profit = Buy Low - Sell High (reversed)
        profit_loss = (trade['buy_price'] - sell_price) * trade['quantity']
    
    # Update database
    query = """
        UPDATE trades_new 
        SET sell_price = %s, profit_loss = %s, sell_time = NOW(), status = 'closed'
        WHERE id = %s
    """
```

### **Before/After Database State:**
```sql
-- BEFORE (Trade Active)
| id | status | buy_price | sell_price | profit_loss | sell_time |
|----|--------|-----------|------------|-------------|-----------|
| 1  | open   | 1500.00   | NULL       | NULL        | NULL      |

-- AFTER (Trade Closed)
| id | status | buy_price | sell_price | profit_loss | sell_time           |
|----|--------|-----------|------------|-------------|---------------------|
| 1  | closed | 1500.00   | 1610.00    | 110.00      | 2025-07-24 15:30:45 |
```

---

## 🔧 Key Configuration

### **Polling Interval:**
```python
self.polling_interval = 60  # Check database every 60 seconds
```

### **Token Mapping (To be customized):**
```python
token_to_stock_mapping = {
    '1594': 'INFTEC',      # Infosys
    '2031': 'INDOIL',      # Indian Oil
    # Add your stock mappings here
}
```

---

## 🚀 System Benefits

✅ **Fully Automated**: No manual intervention needed  
✅ **Real-Time Monitoring**: Instant price condition checking  
✅ **Dynamic Adaptation**: Auto-discovers new trades  
✅ **Risk Management**: Automatic stop-loss execution  
✅ **Profit Taking**: Automatic target achievement  
✅ **Database Sync**: Always reflects current trade status  

---

## 🛠️ Next Steps

1. **Replace Token Mapping**: Use your actual stock dataset
2. **Real API Integration**: Replace dummy HTTP calls with actual trading API
3. **Add Logging**: Enhanced trade execution logs
4. **Testing**: Test with sample trades in your database

The system is now **fully autonomous** and will handle your trades 24/7! 🤖📈