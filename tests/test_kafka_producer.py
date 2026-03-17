"""Tests for Kafka producer schemas and event construction."""

from __future__ import annotations

import json
from datetime import date

import pytest

from market_data.kafka_producers.schemas import (
    CorporateActionEvent,
    OHLCVEvent,
    SymbolMasterEvent,
    corporate_action_event_from_record,
    ohlcv_event_from_record,
    symbol_event_from_record,
)
from market_data.models.corporate_actions import ActionType


class TestOHLCVEvent:
    def test_serialises_to_valid_json(self):
        event = OHLCVEvent(
            symbol="RELIANCE",
            trade_date="2024-03-15",
            open=2900.0,
            high=2950.0,
            low=2880.0,
            close=2930.0,
            volume=1000000,
        )
        data = json.loads(event.to_bytes())
        assert data["symbol"] == "RELIANCE"
        assert data["close"] == pytest.approx(2930.0)
        assert data["volume"] == 1000000
        assert "event_id" in data
        assert "event_time" in data

    def test_key_is_symbol_bytes(self):
        event = OHLCVEvent(
            symbol="TCS",
            trade_date="2024-03-15",
            open=3800.0,
            high=3850.0,
            low=3780.0,
            close=3820.0,
            volume=500000,
        )
        assert event.key == b"TCS"

    def test_none_fields_omitted_from_json(self):
        event = OHLCVEvent(
            symbol="INFY",
            trade_date="2024-03-15",
            open=1500.0,
            high=1530.0,
            low=1490.0,
            close=1520.0,
            volume=200000,
            isin=None,  # should be omitted
        )
        data = json.loads(event.to_bytes())
        assert "isin" not in data


class TestOHLCVEventFromRecord:
    def test_converts_record_dict(self):
        record = {
            "symbol": "HDFC",
            "trade_date": date(2024, 3, 15),
            "open": 1600.0,
            "high": 1650.0,
            "low": 1580.0,
            "close": 1630.0,
            "volume": 750000,
            "series": "EQ",
            "isin": "INE001A01036",
        }
        event = ohlcv_event_from_record(record)
        assert event.symbol == "HDFC"
        assert event.trade_date == "2024-03-15"
        assert event.close == pytest.approx(1630.0)
        assert event.isin == "INE001A01036"


class TestSymbolMasterEvent:
    def test_serialises_correctly(self):
        event = SymbolMasterEvent(
            symbol="TCS",
            isin="INE467B01029",
            company_name="Tata Consultancy Services",
            series="EQ",
            in_nifty50=True,
        )
        data = json.loads(event.to_bytes())
        assert data["symbol"] == "TCS"
        assert data["in_nifty50"] is True

    def test_key_is_symbol_bytes(self):
        event = SymbolMasterEvent(
            symbol="WIPRO",
            isin=None,
            company_name=None,
            series=None,
        )
        assert event.key == b"WIPRO"


class TestSymbolEventFromRecord:
    def test_converts_record(self):
        record = {
            "symbol": "WIPRO",
            "isin": "INE075A01022",
            "company_name": "Wipro Limited",
            "series": "EQ",
            "in_nifty50": False,
            "in_nifty100": True,
        }
        event = symbol_event_from_record(record)
        assert event.symbol == "WIPRO"
        assert event.isin == "INE075A01022"
        assert event.in_nifty100 is True


class TestCorporateActionEvent:
    def test_serialises_correctly(self):
        event = CorporateActionEvent(
            symbol="RELIANCE",
            action_type="DIVIDEND",
            ex_date="2024-03-15",
            dividend_amount=10.0,
        )
        data = json.loads(event.to_bytes())
        assert data["symbol"] == "RELIANCE"
        assert data["action_type"] == "DIVIDEND"
        assert data["dividend_amount"] == pytest.approx(10.0)

    def test_none_fields_omitted(self):
        event = CorporateActionEvent(
            symbol="TCS",
            action_type="BONUS",
            ex_date="2024-03-15",
            ratio_numerator=None,
        )
        data = json.loads(event.to_bytes())
        assert "ratio_numerator" not in data


class TestCorporateActionEventFromRecord:
    def test_converts_dividend_record(self):
        record = {
            "symbol": "RELIANCE",
            "action_type": ActionType.DIVIDEND,
            "ex_date": date(2024, 3, 15),
            "dividend_amount": 10.0,
            "isin": "INE002A01018",
        }
        event = corporate_action_event_from_record(record)
        assert event.symbol == "RELIANCE"
        assert event.action_type == "DIVIDEND"
        assert event.ex_date == "2024-03-15"
        assert event.dividend_amount == pytest.approx(10.0)

    def test_converts_bonus_record(self):
        record = {
            "symbol": "TCS",
            "action_type": ActionType.BONUS,
            "ex_date": "2024-03-15",
            "ratio_numerator": 1.0,
            "ratio_denominator": 2.0,
        }
        event = corporate_action_event_from_record(record)
        assert event.action_type == "BONUS"
        assert event.ratio_numerator == 1.0
