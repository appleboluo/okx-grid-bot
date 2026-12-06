"""欧易接口封装（基于 ccxt / ccxt.pro）。

PublicOKX：同步，只读行情，用于下载回测数据。
AsyncOKX ：异步 + WebSocket，用于模拟盘 / 实盘交易。
"""
import asyncio

import ccxt

from common import ConfigError


def _ws_443(ex):
    """欧易要求 WebSocket 改用 443 端口（8443 即将停用，连上会先收到一条通知，ccxt 会把它当成错误断开）。
    必须在 set_sandbox_mode 之前调用（它会把正式盘 / 模拟盘地址互换）。"""
    for k in ("api", "test"):
        u = (ex.urls.get(k) or {}).get("ws")
        if isinstance(u, str):
            ex.urls[k]["ws"] = u.replace(":8443/", ":443/")


def _bad_key(s):
    return not s or "在这里填" in str(s)


def _find_symbol(ex, inst_id):
    sym = next((m["symbol"] for m in ex.markets.values() if m["id"] == inst_id), None)
    if not sym:
        raise ConfigError(f"找不到交易品种 {inst_id}，请写成 BTC-USDT-SWAP 这种格式")
    if not ex.market(sym).get("swap"):
        raise ConfigError(f"{inst_id} 不是永续合约，请用 -SWAP 结尾的品种")
    return sym


# ====================================================================== 回测数据
class PublicOKX:
    def __init__(self, cfg):
        self.ex = ccxt.okx({"enableRateLimit": True, "options": {"defaultType": "swap"}})
        try:
            self.ex.load_markets()
        except ccxt.NetworkError as e:
            raise ConfigError(f"连不上欧易服务器，请检查网络（需要能打开 okx.com）。\n详情：{e}")
        self.inst_id = str(cfg.get("symbol", "")).upper().strip()
        self.symbol = _find_symbol(self.ex, self.inst_id)

    def fetch_ohlcv(self, timeframe, since, limit=100):
        return self.ex.fetch_ohlcv(self.symbol, timeframe, since=since, limit=limit)

    def funding_history(self, since):
        """历史资金费率 [(时间戳, 费率)]。欧易只提供最近约 3 个月。"""
        try:
            rows = self.ex.fetch_funding_rate_history(self.symbol, since, None, {"paginate": True})
        except Exception:
            rows = self.ex.fetch_funding_rate_history(self.symbol, None, 100)
        out = {int(r["timestamp"]): float(r["fundingRate"]) for r in rows if r.get("fundingRate") is not None}
        return sorted((t, v) for t, v in out.items() if t >= since)


# ====================================================================== 交易
class AsyncOKX:
    def __init__(self, cfg, mode):
        import ccxt.pro as ccxtpro
        self.mode = mode
        k = (cfg.get("api") or {}).get(mode) or {}
        if any(_bad_key(k.get(x)) for x in ("api_key", "secret", "passphrase")):
            raise ConfigError(f"config.yaml 里 api → {mode} 的三项密钥还没填好")
        self.ex = ccxtpro.okx({
            "apiKey": str(k["api_key"]).strip(), "secret": str(k["secret"]).strip(),
            "password": str(k["passphrase"]).strip(),
            "enableRateLimit": True, "options": {"defaultType": "swap"},
        })
        _ws_443(self.ex)                    # 正式盘和模拟盘都改用 443 端口
        if mode == "demo":
            self.ex.set_sandbox_mode(True)
        self.inst_id = str(cfg.get("symbol", "")).upper().strip()
        self.margin_mode = cfg.get("margin_mode", "cross")
        self.post_only = bool(cfg.get("run", {}).get("post_only", True))

    async def load(self):
        try:
            await self.ex.load_markets()
        except ccxt.NetworkError as e:
            raise ConfigError(f"连不上欧易服务器，请检查网络（需要能打开 okx.com）。\n详情：{e}")
        self.symbol = _find_symbol(self.ex, self.inst_id)
        self.market = self.ex.market(self.symbol)
        self.coin = self.market["base"]
        self.contract_size = float(self.market.get("contractSize") or 1)
        self.min_contracts = float((self.market.get("limits", {}).get("amount", {}) or {}).get("min") or 0)
        prec = self.market.get("precision") or {}
        self.tick = float(prec.get("price") or 0)          # 价格最小变动（ccxt 对欧易用 TICK_SIZE 模式）
        self.lot = float(prec.get("amount") or 0)          # 数量（张）最小变动

    async def close(self):
        try:
            await self.ex.close()
        except Exception:
            pass

    # ---------- 数量 ----------
    def round_contracts(self, c):
        try:
            return float(self.ex.amount_to_precision(self.symbol, c))
        except Exception:
            return 0.0

    def coin_to_contracts(self, qty_coin):
        c = self.round_contracts(qty_coin / self.contract_size)
        if c <= 0 or (self.min_contracts and c < self.min_contracts):
            min_coin = (self.min_contracts or 1) * self.contract_size
            raise ConfigError(f"每格数量太小：{qty_coin:.8g} {self.coin}，{self.inst_id} 最少 {min_coin:g} {self.coin}。"
                              f"请调大 usdt_per_grid")
        return c

    # ---------- 行情 ----------
    async def price(self):
        return float((await self.ex.fetch_ticker(self.symbol))["last"])

    async def watch_price(self):
        return float((await self.ex.watch_ticker(self.symbol))["last"])

    async def watch_book(self):
        """盘口买一卖一（WebSocket）。返回 {bid, ask, bid_sz, ask_sz, ts（交易所时间，毫秒）, recv（本地接收时间，秒）}"""
        import time
        ob = await self.ex.watch_order_book(self.symbol, 5)
        b, a = (ob.get("bids") or [[None, 0]])[0], (ob.get("asks") or [[None, 0]])[0]
        return {"bid": b[0], "ask": a[0], "bid_sz": b[1], "ask_sz": a[1], "ts": ob.get("timestamp"), "recv": time.time()}

    async def trade_fee(self):
        """当前账户在这个合约上的真实费率（GET /api/v5/account/trade-fee）。返回 {maker, taker}（正 = 付出）；失败返回 None。"""
        try:
            f = await self.ex.fetch_trading_fee(self.symbol)
            return {"maker": float(f["maker"]), "taker": float(f["taker"])}
        except Exception:
            return None

    @staticmethod
    def _brief(o):
        """订单要点：filled = 累计成交张数（不是最近一笔），fee = 累计手续费（USDT，正 = 付出）。"""
        fee = (o.get("fee") or {}).get("cost")
        return {"id": o.get("id"), "status": o.get("status"), "filled": o.get("filled"),
                "average": o.get("average") or o.get("price"), "fee": fee, "client_id": o.get("clientOrderId"),
                "side": o.get("side"), "price": o.get("price"), "amount": o.get("amount")}

    async def watch_orders(self):
        """WebSocket 订单推送：返回 [{'id','status','filled','average','fee','client_id'}]"""
        orders = await self.ex.watch_orders(self.symbol)
        return [self._brief(o) for o in orders]

    async def closed_candles(self, timeframe, limit=200):
        rows = await self.ex.fetch_ohlcv(self.symbol, timeframe, limit=limit)
        tf_ms = self.ex.parse_timeframe(timeframe) * 1000
        now = self.ex.milliseconds()
        return [r[:6] for r in rows if r[0] + tf_ms <= now]

    async def funding_rate(self):
        try:
            return float((await self.ex.fetch_funding_rate(self.symbol)).get("fundingRate") or 0)
        except Exception:
            return 0.0

    async def funding_info(self):
        """(当前资金费率, 下一次结算时间毫秒)。不同币种结算间隔不同（1 / 2 / 4 / 8 小时），以交易所为准。"""
        try:
            f = await self.ex.fetch_funding_rate(self.symbol)
            nxt = f.get("fundingTimestamp") or f.get("nextFundingTimestamp")
            return float(f.get("fundingRate") or 0), int(nxt) if nxt else None
        except Exception:
            return 0.0, None

    # ---------- 账户 ----------
    async def setup(self, leverage):
        notes = []
        try:
            await self.ex.set_position_mode(False, self.symbol)
        except Exception as e:
            notes.append(f"设置单向持仓模式未成功（账户本来就是单向持仓可忽略）：{str(e)[:100]}")
        await self.ex.set_leverage(leverage, self.symbol, {"mgnMode": self.margin_mode})
        return notes

    async def equity(self):
        bal = await self.ex.fetch_balance()
        return float((bal.get("total") or {}).get("USDT") or 0)

    async def position(self):
        """持仓张数：正 = 多，负 = 空"""
        total = 0.0
        for p in await self.ex.fetch_positions([self.symbol]):
            if p.get("symbol") != self.symbol:
                continue
            c = abs(float(p.get("contracts") or 0))
            total += -c if p.get("side") == "short" else c
        return total

    # ---------- 下单 ----------
    async def place_limit(self, side, contracts, price, client_id=None, reduce_only=False):
        """client_id：客户端订单号。响应超时时可以用它查回这笔单，避免重复下单。
        reduce_only：只减仓（事件保护期间的减仓挂单用）：交易所保证它不会反向开仓。"""
        p = float(self.ex.price_to_precision(self.symbol, price))
        params = {"tdMode": self.margin_mode}
        if reduce_only:
            params["reduceOnly"] = True
        if client_id:
            params["clOrdId"] = client_id
        if self.post_only:
            params["postOnly"] = True       # 只做挂单方：保证按挂单费率成交，绝不变成吃单
        o = await self.ex.create_order(self.symbol, "limit", side, contracts, p, params)
        return o["id"]

    async def place_market(self, side, contracts, reduce_only=False, client_id=None):
        """返回订单号。reduce_only = 只减仓：平仓时用，绝不会反向开仓。"""
        params = {"tdMode": self.margin_mode}
        if reduce_only:
            params["reduceOnly"] = True
        if client_id:
            params["clOrdId"] = client_id
        o = await self.ex.create_order(self.symbol, "market", side, contracts, None, params)
        return o.get("id")

    async def cancel(self, oid):
        """返回 True 只代表交易所受理了撤单；是否真的撤掉，要再查挂单列表。"""
        try:
            await self.ex.cancel_order(oid, self.symbol)
            return True
        except ccxt.OrderNotFound:
            return True                     # 已经不在了（成交或已撤）
        except Exception:
            return False

    async def order_status(self, oid):
        return (await self.ex.fetch_order(oid, self.symbol)).get("status")

    async def order_info(self, oid=None, client_id=None):
        """按订单号或客户端订单号查订单，返回要点；找不到抛 ccxt.OrderNotFound。"""
        params = {"clOrdId": client_id} if client_id else {}
        return self._brief(await self.ex.fetch_order(oid or "", self.symbol, params))

    async def open_orders(self):
        """当前挂单要点列表（含累计成交量和客户端订单号）。"""
        return [self._brief(o) for o in await self.ex.fetch_open_orders(self.symbol)]

    async def open_order_ids(self):
        return {o["id"] for o in await self.open_orders()}

    async def cancel_all(self):
        ids = await self.open_order_ids()
        res = await asyncio.gather(*(self.cancel(i) for i in ids))
        return sum(res)

    async def order_fills(self, oid):
        """按订单号查成交历史（欧易保留 3 个月；订单详情里撤销且没成交的只保留约 2 小时）。
        返回 {filled: 成交张数, average: 成交均价, fee: 手续费（正 = 付出）, n: 成交笔数}；没有成交时 filled = 0。"""
        rows, after = [], None
        for _ in range(5):
            q = {"instType": "SWAP", "instId": self.inst_id, "ordId": str(oid), "limit": "100"}
            if after:
                q["after"] = after
            d = (await self.ex.privateGetTradeFillsHistory(q)).get("data") or []
            rows += d
            if len(d) < 100:
                break
            after = d[-1]["billId"]
        filled = sum(float(x["fillSz"]) for x in rows)
        cost = sum(float(x["fillSz"]) * float(x["fillPx"]) for x in rows)
        return {"filled": filled, "average": cost / filled if filled else None,
                "fee": -sum(float(x.get("fee") or 0) for x in rows), "n": len(rows)}

    async def funding_paid(self, since_ms):
        """since_ms 以来本品种实际收付的资金费合计（USDT，正 = 收到）。查询失败返回 None。"""
        try:
            rows = await self.ex.fetch_funding_history(self.symbol, since_ms)
        except Exception:
            return None
        return sum(float(r.get("amount") or 0) for r in rows if (r.get("timestamp") or 0) >= since_ms)


# ====================================================================== 影子账户行情
class LiveTradeFeed:
    """欧易「正式盘」的实时逐笔成交（公开数据，不需要密钥）。
    模拟盘运行时，用它来检验「同样的挂单在真实市场里能不能成交」。"""

    def __init__(self, inst_id):
        import ccxt.pro as ccxtpro
        self.ex = ccxtpro.okx({"enableRateLimit": True, "options": {"defaultType": "swap"}})
        _ws_443(self.ex)
        self.inst_id = inst_id
        self.symbol = None

    async def load(self):
        await self.ex.load_markets()
        self.symbol = _find_symbol(self.ex, self.inst_id)

    async def watch_full(self):
        """逐笔成交（含数量、主动方向）：[(时间戳毫秒, 价格, 数量, 'buy'/'sell')]，录制回放数据用。"""
        trades = await self.ex.watch_trades(self.symbol)
        return [(int(t["timestamp"]), float(t["price"]), float(t.get("amount") or 0), t.get("side") or "")
                for t in trades]

    async def watch_book(self):
        """正式盘买一卖一（公开数据）：(交易所时间毫秒, bid, bid_sz, ask, ask_sz)"""
        ob = await self.ex.watch_order_book(self.symbol, 5)
        b, a = (ob.get("bids") or [[None, 0]])[0], (ob.get("asks") or [[None, 0]])[0]
        return (ob.get("timestamp"), b[0], b[1], a[0], a[1])

    async def watch(self):
        """返回 [(时间戳毫秒, 价格)]"""
        trades = await self.ex.watch_trades(self.symbol)
        return [(int(t["timestamp"]), float(t["price"])) for t in trades]

    async def close(self):
        try:
            await self.ex.close()
        except Exception:
            pass
