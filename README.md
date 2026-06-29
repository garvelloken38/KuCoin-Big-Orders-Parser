# KuCoin-Big-Orders-Parser
## Big orders tracker for the **KuCoin** exchange, operating across both Spot  and Futures markets.
### The tool monitors real-time Level 2 Order Book updates and calculates volume deltas. Based on the order's distance from the current market price (Mid Price), the algorithm classifies the actions of large market participants into three categories: liquidity addition (**ADD**), order execution by a market taker (**FILL**), or order cancellation (**CANCEL**).All detected large orders are automatically saved to a local SQLite database named big_orders.db into orders_futures and orders_spot.

### Crucial Note for Spot Trading: Unlike the futures script, the Spot parser strictly requires Private API credentials (in options.json). This is because KuCoin enforces mandatory API authentication to fetch full Level 2 order book snapshots via their API v3 endpoints. So 
