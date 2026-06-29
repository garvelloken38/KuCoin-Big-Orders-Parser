import time
import json
import sqlite3
import websocket
import requests
from threading import Thread, Lock
from queue import Queue
from datetime import datetime

conn = sqlite3.connect('big_orders.db',detect_types=sqlite3.PARSE_DECLTYPES, check_same_thread=False)
cursor = conn.cursor()
cursor.execute('''
    CREATE TABLE IF NOT EXISTS orders_futures (
        coin TEXT,
        side TEXT,
        price TEXT,
        volume_contracts INTEGER,
        mid_price FLOAT,
        ts INTEGER
    )
''')
conn.commit()

db_lock = Lock()
price_lock = Lock()

target_coins = ["BTCUSDT","ETHUSDT", "FARTCOINUSDT", "ZECUSDT", "GRAMUSDT", "BILLUSDT","XMRUSDT"]
threshold = 0.02

nsymbol = dict()
nsymbol_r = dict()

# The API symbols do not match the trading pair ticker
# Make 2 dicts 
price_list = requests.get("https://api-futures.kucoin.com/api/v1/contracts/active").json()
for i in price_list["data"]:
    if i["settleCurrency"] == "USDT":
        # Extract the ticker from the file; if it is Bitcoin, change it to BTC
        base = i["baseCurrency"] if i["baseCurrency"] != "XBT" else "BTC"
        # Dictionary format: ticker - api_symbol, contract_size, 24h_volume_usdt
        nsymbol[f"{base}USDT"] = (i["symbol"], float(i["multiplier"]), i["turnoverOf24h"])
        # Dictionary format: api-symbol - ticker
        nsymbol_r[f"{i["symbol"]}"] = f"{base}USDT"

subscription_symbols = ",".join([nsymbol[coin][0] for coin in target_coins])

data_queue = Queue()


def order_processor():
    global local_order_book
    
    while True:
        item = data_queue.get()
        raw_data = item[0]
        snapshot_price = item[1]

        try:
            # Get the trading pair name in API format
            coin = raw_data["topic"].split(":")[-1]
            # Use it to get the contract size and ticker
            coin = nsymbol_r[coin]

            mid_price = snapshot_price[coin]
            # Verify that changes are up to date 
            if raw_data["data"]["sequence"] > local_order_book[coin]["sequence"]:

                change = raw_data["data"]["change"]
                price, side, vol = change.split(",")
                vol = int(vol)
                side = "bids" if side == "buy" else "asks"
                ts = raw_data['data']['timestamp']
                old_vol = int(local_order_book[coin][side].get(price, 0))
                delta_cont = vol - old_vol

                multiplier = nsymbol[coin][1]
                delta_usdt = round(delta_cont*multiplier*float(price),2)

                # If volume (in USDT) exceeds the set threshold
                if abs(delta_usdt) >= threshold*nsymbol[coin][2]:

                    if delta_cont > 0:
                        action = "ADD"
                    else:
                        action = "FILL" if abs((float(price) - mid_price) / mid_price) <= 0.0005 else "CANCEL"

                    with db_lock:
                        cursor.execute("INSERT INTO orders_futures VALUES (?, ?, ?, ?, ?, ?)", (coin[:-4], side[:3].upper(), 
                                                                                price, delta_cont, mid_price, ts))
                        conn.commit()

                    f_time = datetime.fromtimestamp(ts/1000).strftime("%H:%M:%S.%f")[:-3]
                    print(f"{coin[:-4]:<10} | {side[:3].upper():<6} | {float(price):<12.4f} | {delta_cont:<15} | {delta_usdt:<15,f} | {mid_price:<14.4f} | {action:<10} | {f_time:<16}")

                if vol == 0:
                    local_order_book[coin][side].pop(price, None)
                        
                else:
                    local_order_book[coin][side][price] = vol

        except Exception as e:

            print(f"error: {e}")

        finally:
            data_queue.task_done()

def on_message(ws, message):
    global current_prices
    data = json.loads(message)

    if 'type' in data:
        if data["type"] == "welcome":   
            ws.send(json.dumps({
                "id":data["id"],
                "type": "subscribe",
                "topic": f"/contractMarket/tickerV2:{subscription_symbols}",   
                "response": "true"
            }))

            ws.send(json.dumps({
                "id":data["id"],
                "type": "subscribe",
                "topic": f"/contractMarket/level2:{subscription_symbols}",   
                "response": "true"
            }))
            print("Successfully subscribed to topics.")

            print("=" * 115)
            print(f"{'COIN':<10} | {'SIDE':<6} | {'PRICE':<12} | {'DELTA (CONTR)':<15} | {'DELTA (USDT)':<15} | {'MID PRICE':<14} | {'ACTION':<10} | {'TIME':<16}")
            print("=" * 115)
        
        elif data["type"] == "ping":
            ws.send(json.dumps({
                "id": data["id"],
                "type": "pong"
            }))
        
        # Get trades data      
        elif data["type"] == "message":

            if data["subject"] == "level2":
                with price_lock:
                    prices_copy = current_prices
                data_queue.put([data, prices_copy])

            elif data["subject"] == "tickerV2":
                coin = nsymbol_r.get( data["topic"].split(":")[-1] )
                with price_lock:
                    current_prices[coin] = ( float(data["data"]["bestBidPrice"]) + float(data["data"]["bestAskPrice"]) )/2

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

        # Fetch current order book snapshots
        for coin in target_coins:
            if coin not in nsymbol:
                print(f"{coin[:-4].upper()} is not traded")
                continue
            snapshot = requests.get("https://api-futures.kucoin.com/api/v1/level2/snapshot", params= {"symbol":nsymbol[coin][0]}).json()["data"]

            local_order_book[coin] = {
                "sequence": snapshot["sequence"], 
                "bids": {str(k):int(v) for k,v in snapshot["bids"]}, 
                "asks": {str(k):int(v) for k,v in snapshot["asks"]}
            }

        # Fetch current mid prices
        for coin in target_coins:
            with price_lock:
                res = requests.get("https://api-futures.kucoin.com/api/v1/ticker", params= {"symbol":nsymbol[coin][0]}).json()["data"]
                current_prices[coin] = ( float(res["bestBidPrice"]) + float(res["bestAskPrice"]) )/2

        # Получаю токен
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
