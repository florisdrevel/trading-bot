import os,sys,time; os.environ["DATA_DIR"]=__import__("tempfile").mkdtemp(); sys.path.insert(0, sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import trade_executor as te; te.time.sleep=lambda *_:None
ex=te.TradeExecutor(te.AccountConfig("T","","","","","")); ex._running=False
moved=[]; ex._move_sl=lambda t,p,r: moved.append(p)
class C:
    def get_positions(self): return [{"symbol":"SOLUSDT","holdSide":"long","total":"1"}]
    def get_symbol_info(self,s): return {"minTradeNum":0.01}
    def get_price(self,s): return 100.3
ex.client=C()
t=te.ActiveTrade(symbol="SOL/USDT",direction="LONG",entry_price=100,size_total=1,sl=0.0,tp1=0,tp2=0,tp3=0,
   leverage=5,risk_usd=0,score=0,session="RECOVERED",confidence="r",open_time=time.time()-200)
ex._check_position(t)
print("PASS no SL jump on recovered trade without SL" if not moved else f"FAIL moved {moved}")
t2=te.ActiveTrade(symbol="SOL/USDT",direction="LONG",entry_price=100,size_total=1,sl=98.0,tp1=102,tp2=0,tp3=0,
   leverage=5,risk_usd=0,score=0,session="RECOVERED",confidence="r",open_time=time.time()-200,trail_callback_pct=2.0)
ex._check_position(t2)
print("PASS recovered trade with 1R trail holds at +0.3%" if not moved else f"FAIL moved {moved}")
