import time
import json
import websocket
import sqlite3
import requests
from threading import Thread, Lock
from queue import Queue
import hmac, hashlib, base64
from decimal import Decimal
from datetime import datetime


with open("./options.json", "r", encoding = "utf-8") as f:
    config = json.load(f)

api_key = config["api"]["key"]
api_secret = config["api"]["secret"]
api_pass = config["api"]["passphrase"]

threshold = 0.02
target_coins = ["BTC-USDT","ETH-USDT", "FARTCOIN-USDT", "ZEC-USDT", "GRAM-USDT", "BILL-USDT","XMR-USDT"]
nsymbol = dict()

data_queue = Queue()

# Verifying all trading pairs are active
for coin in target_coins.copy():

    ticker_list = requests.get("https://api.kucoin.com/api/v1/market/stats", params = {"symbol":coin}).json()["data"]
    
    if ticker_list["volValue"] is None:
         print(f"{coin[:-5].upper()} is not traded")
         target_coins.remove(coin)
         continue

    # Dictionary format: ticker - 24h_volume_usdt
    nsymbol[coin] = float(ticker_list["volValue"])


subscription_symbols = ",".join(target_coins)


conn = sqlite3.connect('big_orders.db',detect_types=sqlite3.PARSE_DECLTYPES, check_same_thread=False)
cursor = conn.cursor()

cursor.execute(''' 
        CREATE TABLE IF NOT EXISTS orders_spot (
               coin TEXT,
               side TEXT,
               price TEXT,
               volume_coins TEXT,
               mid_price REAL,
               ts INTEGER)
                ''')
conn.commit()

db_lock = Lock()
price_lock = Lock()   

def order_processor():
    global local_order_book
    
    while True:
        item = data_queue.get()
        raw_data = item[0]
        snapshot_price = item[1]

        try:
            # Get the trading pair name in API format
            coin = raw_data["topic"].split(":")[-1]
            mid_price = float(snapshot_price[coin])

            seq_end = int(raw_data["data"]["sequenceEnd"])
            seq_curr = int(local_order_book[coin]["sequence"])

            # Verify that changes are up to date  
            if seq_end > seq_curr:
                changes = raw_data["data"]["changes"]
                ts = raw_data["data"]["time"]

                for side in changes.keys():

                    for change in changes[side]:

                        price, vol, sequence = change

                        if int(sequence) > seq_curr:

                            old_vol = local_order_book[coin][side].get(price, 0.0)
                            delta = Decimal(vol) - Decimal(old_vol)
                            delta_usdt = round(float(delta)*float(price),2)
                            
                            if abs(delta_usdt) >= threshold*nsymbol[coin]:
                                if delta > 0:
                                    action = "ADD"
                                else:
                                    action = "FILL" if abs((float(price) - mid_price) / mid_price) <= 0.0005 else "CANCEL"
                                
                                with db_lock:
                                    cursor.execute("INSERT INTO orders_spot VALUES (?, ?, ?, ?, ?, ?)", (coin[:-5], side[:3].upper(), 
                                                                                price, str(delta), mid_price, ts))
                                    conn.commit()

                                f_time = datetime.fromtimestamp(ts/1000).strftime("%H:%M:%S.%f")[:-3]

                                print(f"{coin[:-5]:<10} | {side[:3].upper():<6} | {float(price):<12.4f} | {delta:<15} | {delta_usdt:<15,f} | {mid_price:<14.4f} | {action:<10} | {f_time:<16}")

                            if float(vol) == 0:
                                local_order_book[coin][side].pop(price, None)
                            else:
                                local_order_book[coin][side][price] = vol


                local_order_book[coin]["sequence"] = seq_end

        except Exception as e:
            print(f"error: {e}")

        finally:
            data_queue.task_done()

def on_message(ws, message):

    data = json.loads(message)

    if 'type' in data:
        if data["type"] == "welcome":

            ws.send(json.dumps({
                "id":data["id"],
                "type": "subscribe",
                "topic": f"/market/ticker:{subscription_symbols}",   
                "response": "true"
            }))

            ws.send(json.dumps({
                "id":data["id"],
                "type": "subscribe",
                "topic": f"/market/level2:{subscription_symbols}",   
                "response": "true"
            }))
            print("Successfully subscribed to topics.")

            print("=" * 115)
            print(f"{'COIN':<10} | {'SIDE':<6} | {'PRICE':<12} | {'DELTA (COINS)':<15} | {'DELTA (USDT)':<15} | {'MID PRICE':<14} | {'ACTION':<10} | {'TIME':<16}")
            print("=" * 115)
            
        elif data["type"] == "ping":
            ws.send(json.dumps({
                "id": data["id"],
                "type": "pong"
            }))
        
        # Get trades data       
        elif data["type"] == "message":

            if data["subject"] == "trade.l2update":
                with price_lock:
                    prices_copy = current_prices.copy()
                data_queue.put([data, prices_copy])

            elif data["subject"] == "trade.ticker":
                coin = data["topic"].split(":")[-1]
                with price_lock:
                    current_prices[coin] = ( float(data["data"]["bestBid"]) + float(data["data"]["bestAsk"]) )/2

        else:
            if data.get("type") == "ack":
                pass
            else:
                print(data)
           
def on_close(ws, close_status_code, close_msg):
    print(f"### closed {close_status_code}, {close_msg}###")

def on_error(ws, message):         
    print(message)  

processor_thread = Thread(target=order_processor, daemon=True)
processor_thread.start()

local_order_book = {}
current_prices = {}

# Wrap in a loop for automatic restart on error
while True:
    try:

        # Fetch current order book snapshot
        
        for coin in target_coins:

            timestamp = str(int(time.time() * 1000))
            endpoint = f"/api/v3/market/orderbook/level2?symbol={coin}"

            str_to_sign = timestamp + 'GET' + endpoint 
            signature = base64.b64encode(hmac.new(api_secret.encode('utf-8'), str_to_sign.encode('utf-8'),hashlib.sha256).digest()).decode('utf-8')

            headers = {"KC-API-KEY": api_key , "KC-API-SIGN": signature, "KC-API-TIMESTAMP":timestamp, "KC-API-PASSPHRASE": api_pass}

            snapshot = requests.get(f"https://api.kucoin.com{endpoint}", headers= headers).json()["data"]

            try:
                local_order_book[coin] = {"sequence": snapshot['sequence'], 
                                          "bids": {k:v for k,v in snapshot["bids"]}, 
                                          "asks": {k:v for k,v in snapshot["asks"]}
                }

            except:
                print(f"Can not load order book for {coin}")

        # Fetch current mid prices
        for coin in target_coins:
            try:
                res = requests.get("https://api.kucoin.com/api/v1/market/orderbook/level1", params= {"symbol":coin}).json()["data"]
                current_prices[coin] = ( float(res["bestBid"]) + float(res["bestAsk"]) )/2
            except:
                print(f"Can not load market price for {coin}")

        # Fetch token
        settings = json.loads(requests.post('https://api.kucoin.com/api/v1/bullet-public').text)
        ws = websocket.WebSocketApp(f"{settings["data"]["instanceServers"][0]["endpoint"]}?token={settings["data"]["token"]}",
                                    on_message=on_message,
                                    on_close= on_close,
                                    on_error= on_error)
        
        ws.run_forever(ping_interval=30, ping_timeout=10)


    # Allow graceful shutdown via CTRL+C
    except KeyboardInterrupt:
        print("Force stop")
        break
    
    except Exception as e:
        print(f"Error {e}")
        time.sleep(5)
