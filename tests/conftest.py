"""Shared *synthetic test fixtures* (not production data) and builders."""

from __future__ import annotations

import pytest


def adverse_payload(safety_id="TEST-1", drug="TESTDRUG", serious="1", reaction="NAUSEA"):
    return {
        "safetyreportid": safety_id,
        "receivedate": "20261201",
        "transmissiondate": "20261202",
        "serious": serious,
        "seriousnessdeath": "0",
        "primarysource": {"reportercountry": "US", "qualification": "3"},
        "patient": {
            "patientsex": "2",
            "patientonsetage": "40",
            "reaction": [{"reactionmeddrapt": reaction}],
            "drug": [{"medicinalproduct": drug, "drugcharacterization": "1"}],
        },
    }


def recall_payload(number="D-001-2026", classification="Class II"):
    return {
        "recall_number": number,
        "event_id": "999",
        "classification": classification,
        "status": "Ongoing",
        "recalling_firm": "Example Pharma Inc",
        "product_description": "Example tablets 10 mg bottles.",
        "reason_for_recall": "Example labelling error.",
        "state": "CA",
        "city": "Example City",
        "distribution_pattern": "Nationwide",
        "product_type": "Drugs",
        "voluntary_mandated": "Voluntary: Firm initiated",
        "recall_initiation_date": "20261115",
        "report_date": "20261201",
        "termination_date": "20261220",
    }


def hospital_payload(fid="123456", name="Example General Hospital", rating="4", state="CA"):
    return {
        "Facility ID": fid,
        "Facility Name": name,
        "Address": "1 Example Way",
        "City": "Example City",
        "State": state,
        "ZIP Code": "90001",
        "County/Parish": "Example County",
        "Hospital Type": "Acute Care Hospitals",
        "Hospital Ownership": "Voluntary non-profit - Private",
        "Emergency Services": "Yes",
        "Hospital overall rating": rating,
    }


@pytest.fixture
def batches():
    bad_ae = adverse_payload(safety_id="TEST-BAD", drug="")
    bad_ae["patient"]["drug"] = [{"drugcharacterization": "1"}]  # no medicinalproduct
    return {
        "adverse_events": [
            adverse_payload(),
            adverse_payload(safety_id="TEST-2", serious="0", reaction="HEADACHE"),
            bad_ae,
        ],
        "drug_recalls": [recall_payload(), recall_payload(number="D-002-2026",
                                                           classification="Class I")],
        "hospitals": [
            hospital_payload(),
            hospital_payload(fid="654321", name="Example Community Hospital",
                             rating="Not Available", state="TX"),
        ],
    }
