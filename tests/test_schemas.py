from src.ingestion.schemas import (
    AdverseEventRaw,
    EnforcementRaw,
    HospitalRaw,
    payload_hash,
)
from tests.conftest import adverse_payload, hospital_payload, recall_payload


def test_adverse_event_flattens_nested_patient():
    m = AdverseEventRaw.model_validate(adverse_payload())
    assert m.safety_report_id == "TEST-1"
    assert m.drug_name == "TESTDRUG"
    assert m.reaction_names == ["NAUSEA"]
    assert m.event_date.isoformat() == "2026-12-01"
    assert m.patient_sex == "2"


def test_enforcement_parses_dates():
    m = EnforcementRaw.model_validate(recall_payload())
    assert m.recall_number == "D-001-2026"
    assert m.event_date.isoformat() == "2026-12-01"
    assert m.initiation_date.isoformat() == "2026-11-15"


def test_hospital_rating_not_available_is_none():
    m = HospitalRaw.model_validate(hospital_payload(rating="Not Available"))
    assert m.overall_rating is None
    assert m.state == "CA"
    assert HospitalRaw.model_validate(hospital_payload(rating="5")).overall_rating == 5


def test_payload_hash_is_stable_and_order_insensitive():
    a = {"b": 1, "a": 2}
    assert payload_hash(a) == payload_hash({"a": 2, "b": 1})
    assert payload_hash(a) != payload_hash({"a": 3, "b": 1})
