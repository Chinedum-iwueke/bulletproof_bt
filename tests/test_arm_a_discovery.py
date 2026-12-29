from bt.institutional.arm_a_discovery import rank


def test_ranked_union():
    ticks = {
        f"X{i}USDT": dict(
            bid1Price="1",
            ask1Price="1.01",
            bid1Size="100",
            ask1Size="100",
            turnover24h=str(i + 1),
            highPrice24h=str(i + 2),
            lowPrice24h="1",
            price24hPcnt=str(i - 60),
            openInterestValue="10",
        )
        for i in range(121)
    }
    rows = {
        "bybit:linear:" + s: dict(product="linear_usdt_perpetual", status="Trading")
        for s in ticks
    }
    ticks["X2USDT"]["turnover24h"] = "NaN"
    rows["bybit:linear:X3USDT"]["status"] = "Settling"
    board = rank(rows, ticks, 100)
    assert board == rank(rows, dict(reversed(list(ticks.items()))), 100)
    assert len(set(board["monitored"])) == 100
    assert len(board["eligible"]) == 119
    assert all(len(set(group)) == 20 for group in board["groups"].values())
    for name, expected in [
        ("gainers", 120),
        ("losers", 0),
        ("volatility", 120),
        ("liquidity", 120),
        ("anomalies", 120),
    ]:
        assert board["groups"][name][0] == f"bybit:linear:X{expected}USDT"
