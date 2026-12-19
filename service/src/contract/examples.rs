//! Illustrative answers for the contract. Tests check that they have the described form.

use serde_json::{Value, json};

pub fn markets() -> Value {
    json!({
        "version": 18342,
        "generatedAt": "2026-12-19T02:15:00.500Z",
        "quotes": [live_price()],
        "comparisons": [{
            "asset": "BTC",
            "currency": "IDR",
            "available": true,
            "reason": null,
            "lowest": { "exchanges": ["indodax"], "value": "871212000", "method": "direct" },
            "highest": {
                "exchanges": ["binance", "tokocrypto"],
                "value": "871524312",
                "method": "converted",
            },
            "difference": "312312",
            "differencePercent": "0.04",
        }],
    })
}

fn live_price() -> Value {
    json!({
        "exchange": "binance",
        "pair": "BTC/USDT",
        "base": "BTC",
        "quote": "USDT",
        "price": "47185.94",
        "priceType": "last_trade",
        "status": "current",
        "statusReason": null,
        "statusSince": "2026-12-19T01:02:11.040Z",
        "lastTradeAt": "2026-12-19T02:15:00.120Z",
        "feedConfirmedAt": "2026-12-19T02:15:00.310Z",
        "liquidityGroup": "binance-shared",
        "comparable": true,
        "idr": {
            "value": "871524312",
            "method": "converted",
            "rate": "18470",
            "rateExchange": "binance",
            "rateTradeAt": "2026-12-19T02:14:49.000Z",
            "usable": true,
            "reason": null,
        },
    })
}

pub fn certain_price() -> Value {
    json!({
        "exchange": "indodax",
        "pair": "BTC/IDR",
        "requestedAt": "2026-12-22T07:05:30Z",
        "price": "871346000",
        "currency": "IDR",
        "priceAt": "2026-12-22T07:05:27Z",
        "detail": "second",
        "certain": true,
        "reason": null,
        "idr": {
            "value": "871346000",
            "method": "direct",
            "rate": null,
            "rateAt": null,
            "reason": null,
        },
    })
}

pub fn uncertain_price() -> Value {
    let mut answer = certain_price();
    answer["requestedAt"] = "2026-12-22T07:25:00Z".into();
    answer["priceAt"] = "2026-12-22T07:19:58Z".into();
    answer["certain"] = false.into();
    answer["reason"] = "recording_gap".into();
    answer
}

pub fn original_period() -> Value {
    json!({
        "exchange": "indodax",
        "pair": "BTC/IDR",
        "interval": "1m",
        "currency": "IDR",
        "recordingStartedAt": "2026-12-21T00:00:00Z",
        "points": [{
            "at": "2026-12-22T07:05:00Z",
            "open": "871212000",
            "high": "871412000",
            "low": "870837000",
            "close": "871346000",
            "volume": "0.0412",
            "trades": 9,
            "detail": "second",
        }],
        "gaps": [{
            "from": "2026-12-22T07:20:00Z",
            "to": "2026-12-22T07:31:00Z",
            "state": "open",
            "detail": null,
        }],
        "nextFrom": null,
    })
}

pub fn converted_period() -> Value {
    json!({
        "exchange": "binance",
        "pair": "BTC/USDT",
        "interval": "1m",
        "currency": "IDR",
        "recordingStartedAt": "2026-12-21T00:00:00Z",
        "points": [
            {
                "at": "2026-12-22T07:05:00Z",
                "close": "871524312",
                "rate": "18470",
                "rateAt": "2026-12-22T07:05:41Z",
                "reason": null,
                "detail": "second",
            },
            {
                "at": "2026-12-22T07:12:00Z",
                "close": null,
                "rate": null,
                "rateAt": null,
                "reason": "rate_too_old",
                "detail": "second",
            },
        ],
        "gaps": [],
        "nextFrom": "2026-12-22T07:13:00Z",
    })
}

pub fn error(code: &str, message: &str) -> Value {
    json!({ "error": { "code": code, "message": message } })
}

pub fn before_recording() -> Value {
    let mut body = error("before_recording", "no prices were recorded at that time");
    body["error"]["recordingStartedAt"] = "2026-12-21T00:00:00Z".into();
    body
}

pub fn interrupted_service() -> Value {
    json!({
        "startedAt": "2026-12-19T01:02:10.512Z",
        "exchanges": [{
            "exchange": "binance",
            "status": "stale",
            "since": "2026-12-19T02:14:47.200Z",
            "lastConfirmedAt": "2026-12-19T02:14:40.200Z",
            "lastRecoveredAt": null,
        }],
        "quotations": [{
            "exchange": "binance",
            "pair": "BTC/USDT",
            "status": "stale",
            "reason": "connection_silent",
            "since": "2026-12-19T02:14:47.200Z",
            "lastConfirmedAt": "2026-12-19T02:14:40.200Z",
            "lastTradeAt": "2026-12-19T02:14:40.118Z",
        }],
        "disruptions": [{
            "exchange": "binance",
            "pairs": ["BTC/IDR", "BTC/USDT", "USDT/IDR"],
            "cause": "connection_silent",
            "startedAt": "2026-12-19T02:14:47.200Z",
            "endedAt": null,
        }],
        "viewers": 214,
        "recording": { "enabled": true, "role": "recording", "queueBytes": 0 },
    })
}
