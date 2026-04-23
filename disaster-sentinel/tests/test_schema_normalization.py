"""
Tests: Schema Normalization
----------------------------
Unit tests for the disaster_event common schema normalization functions
used across NWS, USGS, and FEMA ingestion DAGs.

Run with: pytest tests/test_schema_normalization.py -v

Author: Rajat Agrawal
Project: disaster-sentinel
"""

import json
import pytest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from dags.ingest_nws_alerts import _normalize_nws_alert, _extract_county_fips, _generate_event_id
from dags.ingest_usgs_streamflow import _normalize_usgs_reading, _compute_risk_level, KNOWN_FLOOD_STAGES
from models.flood_risk_scorer import FloodRiskScorer, RiskFeatures

INGESTED_AT = "2024-09-26T14:32:11Z"

# ─── NWS Normalization Tests ──────────────────────────────────────────────────

class TestNWSNormalization:

    def _make_nws_feature(self, event="Flood Warning", severity="Severe",
                           county_fips=None, area_desc="Harris County, TX"):
        geocode = {"SAME": [f"0{county_fips}" if county_fips else "048201"]}
        return {
            "properties": {
                "id": "TEST-NWS-001",
                "event": event,
                "severity": severity,
                "areaDesc": area_desc,
                "headline": "Test flood warning",
                "description": "Test description",
                "onset": "2024-09-26T14:00:00Z",
                "expires": "2024-09-26T23:00:00Z",
                "geocode": geocode,
                "parameters": {}
            }
        }

    def test_flood_warning_normalization(self):
        feature = self._make_nws_feature("Flood Warning", "Severe")
        result = _normalize_nws_alert(feature, "48201", INGESTED_AT)

        assert result is not None
        assert result["source"] == "NWS"
        assert result["event_type"] == "FLOOD_WARNING"
        assert result["severity"] == "SEVERE"
        assert result["county_fips"] == "48201"
        assert result["state"] == "TX"
        assert result["alert_generated"] == False
        assert result["schema_version"] == "1.0.0"

    def test_tornado_warning_normalization(self):
        feature = self._make_nws_feature("Tornado Warning", "Extreme",
                                          area_desc="Moore County, OK")
        result = _normalize_nws_alert(feature, "40097", INGESTED_AT)
        assert result is not None
        assert result["event_type"] == "TORNADO_WARNING"
        assert result["severity"] == "EXTREME"

    def test_unknown_event_type_returns_none(self):
        feature = self._make_nws_feature("Beach Hazard Statement", "Minor")
        result = _normalize_nws_alert(feature, "48201", INGESTED_AT)
        assert result is None

    def test_sms_length_of_headline(self):
        feature = self._make_nws_feature("Flood Warning", "Severe")
        result = _normalize_nws_alert(feature, "48201", INGESTED_AT)
        assert result is not None
        assert len(result["headline"]) <= 500

    def test_event_id_is_deterministic(self):
        id1 = _generate_event_id("NWS-001", "48201")
        id2 = _generate_event_id("NWS-001", "48201")
        assert id1 == id2

    def test_event_id_differs_by_county(self):
        id1 = _generate_event_id("NWS-001", "48201")
        id2 = _generate_event_id("NWS-001", "37021")
        assert id1 != id2

    def test_fips_extraction_from_same_code(self):
        properties = {"geocode": {"SAME": ["048201", "048113"]}}
        fips_list = _extract_county_fips(properties)
        assert "48201" in fips_list
        assert "48113" in fips_list

    def test_parameters_stored_as_json(self):
        feature = self._make_nws_feature("Flood Warning", "Severe")
        result = _normalize_nws_alert(feature, "48201", INGESTED_AT)
        assert result is not None
        # parameters must be JSON-serializable string
        params = json.loads(result["parameters"])
        assert isinstance(params, dict)

    def test_alert_languages_initialized_empty(self):
        feature = self._make_nws_feature("Flood Warning", "Severe")
        result = _normalize_nws_alert(feature, "48201", INGESTED_AT)
        assert result is not None
        languages = json.loads(result["alert_languages"])
        assert languages == []


# ─── USGS Normalization Tests ────────────────────────────────────────────────

class TestUSGSNormalization:

    def test_critical_flood_event(self):
        """Gage height 50% above flood stage should create CRITICAL event."""
        site_info = {"name": "Buffalo Bayou at Houston TX", "flood_stage_ft": 22.0, "fips": "48201"}
        result = _normalize_usgs_reading(
            site_code="08074000",
            gage_height_ft=33.0,  # 50% above flood stage
            timestamp_utc="2024-09-26T14:00:00Z",
            ingested_at=INGESTED_AT,
            site_info=site_info
        )
        assert result is not None
        assert result["source"] == "USGS"
        assert result["risk_level"] == "CRITICAL"
        assert result["event_type"] == "STREAM_GAUGE_CRITICAL"
        assert result["severity"] == "EXTREME"

    def test_high_flood_event(self):
        """Gage height 20% above flood stage should be HIGH."""
        site_info = {"name": "Test River", "flood_stage_ft": 20.0, "fips": "48201"}
        result = _normalize_usgs_reading(
            site_code="TEST001",
            gage_height_ft=24.0,  # 20% above
            timestamp_utc="2024-09-26T14:00:00Z",
            ingested_at=INGESTED_AT,
            site_info=site_info
        )
        assert result is not None
        assert result["risk_level"] == "HIGH"

    def test_below_threshold_returns_none(self):
        """Gage height below 75% of flood stage should return None (not worth tracking)."""
        site_info = {"name": "Test River", "flood_stage_ft": 20.0, "fips": "48201"}
        result = _normalize_usgs_reading(
            site_code="TEST001",
            gage_height_ft=10.0,  # 50% of flood stage — below threshold
            timestamp_utc="2024-09-26T14:00:00Z",
            ingested_at=INGESTED_AT,
            site_info=site_info
        )
        assert result is None

    def test_exceedance_computed_correctly(self):
        """Exceedance percentage should be computed as (height/stage - 1) * 100."""
        site_info = {"name": "Test River", "flood_stage_ft": 20.0, "fips": "48201"}
        result = _normalize_usgs_reading(
            site_code="TEST001",
            gage_height_ft=24.0,  # 20% above
            timestamp_utc="2024-09-26T14:00:00Z",
            ingested_at=INGESTED_AT,
            site_info=site_info
        )
        assert result is not None
        params = json.loads(result["parameters"])
        assert abs(params["exceedance_pct"] - 20.0) < 0.1

    def test_risk_level_thresholds(self):
        """Test all risk level thresholds."""
        risk_level, exceedance = _compute_risk_level(33.0, 22.0)  # 50% above = CRITICAL
        assert risk_level == "CRITICAL"

        risk_level, exceedance = _compute_risk_level(26.4, 22.0)  # 20% above = HIGH
        assert risk_level == "HIGH"

        risk_level, exceedance = _compute_risk_level(22.0, 22.0)  # At flood stage = MODERATE
        assert risk_level == "MODERATE"

        risk_level, exceedance = _compute_risk_level(10.0, 22.0)  # 54% below = MINIMAL
        assert risk_level == "MINIMAL"


# ─── Risk Scorer Tests ────────────────────────────────────────────────────────

class TestFloodRiskScorer:

    def setup_method(self):
        self.scorer = FloodRiskScorer()

    def _make_features(self, gage_exceedance=0.0, severity="UNKNOWN",
                        declarations_10yr=0, declarations_1yr=0,
                        is_major_river=False, month=6):
        return RiskFeatures(
            event_id="TEST-001",
            county_fips="48201",
            source="USGS",
            gage_exceedance_pct=gage_exceedance,
            nws_severity=severity,
            declarations_10yr=declarations_10yr,
            declarations_5yr=0,
            declarations_1yr=declarations_1yr,
            is_major_river=is_major_river,
            month=month,
        )

    def test_score_is_between_0_and_1(self):
        features = self._make_features(gage_exceedance=50.0, severity="SEVERE")
        result = self.scorer.score(features)
        assert 0.0 <= result.raw_score <= 1.0

    def test_high_exceedance_produces_high_score(self):
        """150%+ above flood stage should trigger CRITICAL rule override."""
        features = self._make_features(gage_exceedance=150.0, severity="EXTREME")
        result = self.scorer.score(features)
        assert result.raw_score >= 0.90
        assert result.rule_override == True
        assert result.risk_level == "CRITICAL"

    def test_low_conditions_produce_low_score(self):
        """Minimal conditions should produce a low score."""
        features = self._make_features(gage_exceedance=-50.0, severity="MINOR",
                                        declarations_10yr=0, month=1)
        result = self.scorer.score(features)
        assert result.raw_score < 0.50

    def test_harvey_like_conditions(self):
        """Harvey-like conditions should score HIGH or CRITICAL."""
        features = self._make_features(
            gage_exceedance=47.3,
            severity="SEVERE",
            declarations_10yr=8,
            declarations_1yr=1,
            is_major_river=True,
            month=8
        )
        result = self.scorer.score(features)
        assert result.risk_level in ("HIGH", "CRITICAL")
        assert result.raw_score >= 0.65

    def test_explanation_is_non_empty(self):
        features = self._make_features(gage_exceedance=30.0, severity="SEVERE")
        result = self.scorer.score(features)
        assert len(result.explanation) > 20

    def test_feature_contributions_sum_to_meaningful_value(self):
        """All feature contributions should be present in output."""
        features = self._make_features(gage_exceedance=25.0)
        result = self.scorer.score(features)
        expected_features = {
            "gage_exceedance_norm", "nws_severity_score",
            "declarations_10yr_norm", "declarations_1yr_norm",
            "is_major_river", "season_risk"
        }
        assert expected_features.issubset(set(result.feature_contributions.keys()))

    def test_batch_scoring(self):
        """Batch scoring should produce one result per input."""
        features_list = [
            self._make_features(gage_exceedance=50.0, severity="SEVERE"),
            self._make_features(gage_exceedance=10.0, severity="MINOR"),
            self._make_features(gage_exceedance=150.0, severity="EXTREME"),
        ]
        results = self.scorer.score_batch(features_list)
        assert len(results) == 3
        # Results should be ordered by input order
        assert results[2].risk_level == "CRITICAL"

    def test_to_dict_serializable(self):
        """RiskScore.to_dict() must be JSON-serializable."""
        features = self._make_features(gage_exceedance=40.0, severity="SEVERE")
        result = self.scorer.score(features)
        score_dict = result.to_dict()
        # Should not raise
        json_str = json.dumps(score_dict)
        assert len(json_str) > 0


# ─── Schema Completeness Tests ────────────────────────────────────────────────

class TestSchemaCompleteness:

    def test_disaster_event_schema_loads(self):
        """The JSON schema file should load without errors."""
        schema_path = os.path.join(
            os.path.dirname(__file__), "..", "schema", "disaster_event.json"
        )
        with open(schema_path) as f:
            schema = json.load(f)

        assert schema.get("title") == "DisasterEvent"
        assert "required" in schema
        assert "properties" in schema

    def test_required_fields_present(self):
        schema_path = os.path.join(
            os.path.dirname(__file__), "..", "schema", "disaster_event.json"
        )
        with open(schema_path) as f:
            schema = json.load(f)

        required = schema.get("required", [])
        assert "event_id" in required
        assert "source" in required
        assert "event_type" in required
        assert "county_fips" in required
        assert "timestamp_utc" in required

    def test_nws_record_has_all_required_fields(self):
        """A normalized NWS record should contain all schema-required fields."""
        schema_path = os.path.join(
            os.path.dirname(__file__), "..", "schema", "disaster_event.json"
        )
        with open(schema_path) as f:
            schema = json.load(f)
        required = schema.get("required", [])

        feature = {
            "properties": {
                "id": "TEST-001", "event": "Flood Warning", "severity": "Severe",
                "areaDesc": "Harris County, TX", "headline": "Test", "description": "Test",
                "onset": "2024-09-26T14:00:00Z", "expires": None, "geocode": {"SAME": ["048201"]},
                "parameters": {}
            }
        }
        result = _normalize_nws_alert(feature, "48201", INGESTED_AT)
        assert result is not None
        for field in required:
            assert field in result, f"Required field '{field}' missing from NWS output"
