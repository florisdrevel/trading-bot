import time
class FakeClient:
    key = "k"
    def __init__(self):
        self.calls = []; self.pos_total = 0.0; self.fail_sl_prices = set()
        self.history = []
    def get_total_equity(self): return 1000.0
    def get_balance(self): return 1000.0
    def get_positions(self, symbol=None):
        return ([{"symbol": "SOLUSDT", "holdSide": "long", "total": str(self.pos_total)}]
                if self.pos_total > 0 else [])
    def get_position(self, symbol):
        p = self.get_positions(); return p[0] if p else None
    def get_symbol_info(self, s): return {"volumePlace": 2, "pricePlace": 3, "minTradeNum": 0.01}
    def get_funding_rate(self, s): return 0.0001
    def set_margin_mode(self, s): return True
    def set_leverage(self, *a): return True
    def place_market_order(self, sym, side, qty, client_oid=None):
        self.calls.append(("market", side, qty)); self.pos_total = qty; return {"orderId": "E1"}
    def get_order_fills(self, s, oid): return [{"price": "100.0"}]
    def place_sl_order(self, sym, size, price, hold_side, client_oid=None):
        if round(price, 6) in self.fail_sl_prices:
            raise Exception("rejected")
        self.calls.append(("sl", size, round(price, 4))); return {"orderId": f"SL{len(self.calls)}"}
    def place_limit_order(self, sym, side, size, price, reduce_only=False, client_oid=None):
        self.calls.append(("limit", side, size, round(price, 4), reduce_only)); return {"orderId": f"L{len(self.calls)}"}
    def cancel_tpsl_orders(self, s): self.calls.append(("cancel_tpsl",)); return True
    def cancel_order(self, s, oid): self.calls.append(("cancel", oid)); return True
    def close_position(self, s, hs): self.calls.append(("close", hs)); self.pos_total = 0; return True
    def get_price(self, s): return 101.0
    def get_position_history(self, s, start_ms): return self.history

