"""Pydantic validation for raw source payloads (schema-on-read at the edge).

openFDA and the CMS datastore are schemaless JSON, so models here are
deliberately permissive (``extra="allow"``) but normalise the fields the
medallion pipeline depends on. Invalid rows are not dropped silently by
ingestion -- they land in Bronze raw JSON and are quarantined in Silver by
``src.quality.dq_checks``. Zero PHI: no patient identifiers exist in these
public feeds (openFDA FAERS public-use extracts are de-identified).
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from typing import Any

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator


def parse_fda_date(value: Any) -> date | None:
    """Parse openFDA ``YYYYMMDD`` (or ISO) dates; return None if unparseable."""
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() == "null":
        return None
    for fmt in ("%Y%m%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(text[:10] if fmt == "%Y-%m-%d" else text, fmt).date()
        except ValueError:
            continue
    return None


def payload_hash(payload: dict[str, Any]) -> str:
    """Stable SHA-256 over canonical JSON -- Bronze idempotency key."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class _Base(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)


class PatientInfo(_Base):
    patient_sex: str | None = Field(default=None, validation_alias="patientsex")
    onset_age: str | None = Field(default=None, validation_alias="patientonsetage")
    reaction_names: list[str] = Field(default_factory=list)
    drug_names: list[str] = Field(default_factory=list)

    @field_validator("reaction_names", "drug_names", mode="before")
    @classmethod
    def _coerce(cls, v: Any) -> Any:  # pragma: no cover - defensive
        return v or []


class AdverseEventRaw(_Base):
    """One openFDA drug/event result."""

    safety_report_id: str | None = Field(default=None, validation_alias="safetyreportid")
    receive_date: date | None = Field(default=None, validation_alias="receivedate")
    transmission_date_raw: str | None = Field(
        default=None, validation_alias="transmissiondate"
    )
    serious: str | None = None
    seriousness_death: str | None = Field(default=None, validation_alias="seriousnessdeath")
    reporter_country: str | None = None
    patient: dict[str, Any] = Field(default_factory=dict)

    @field_validator("receive_date", mode="before")
    @classmethod
    def _parse_receive(cls, v: Any) -> Any:
        return parse_fda_date(v) if isinstance(v, (str, int)) else v

    @property
    def drug_name(self) -> str | None:
        for drug in self.patient.get("drug") or []:
            if isinstance(drug, dict) and drug.get("medicinalproduct"):
                return str(drug["medicinalproduct"]).strip().upper()
        return None

    @property
    def reaction_names(self) -> list[str]:
        out: list[str] = []
        for reaction in self.patient.get("reaction") or []:
            if isinstance(reaction, dict) and reaction.get("reactionmeddrapt"):
                out.append(str(reaction["reactionmeddrapt"]).strip().upper())
        return out

    @property
    def patient_sex(self) -> str | None:
        v = self.patient.get("patientsex")
        return str(v) if v is not None else None

    @property
    def event_date(self) -> date | None:
        return self.receive_date or parse_fda_date(self.transmission_date_raw)


class EnforcementRaw(_Base):
    """One openFDA drug/enforcement (recall) result."""

    recall_number: str | None = Field(default=None, validation_alias="recall_number")
    event_id: str | None = Field(default=None, validation_alias="event_id")
    classification: str | None = None
    status: str | None = None
    recalling_firm: str | None = Field(default=None, validation_alias="recalling_firm")
    product_description: str | None = Field(
        default=None, validation_alias="product_description"
    )
    reason_for_recall: str | None = Field(default=None, validation_alias="reason_for_recall")
    state: str | None = None
    city: str | None = None
    distribution_pattern: str | None = Field(
        default=None, validation_alias="distribution_pattern"
    )
    product_type: str | None = Field(default=None, validation_alias="product_type")
    voluntary_mandated: str | None = Field(
        default=None, validation_alias="voluntary_mandated"
    )
    initiation_date: date | None = Field(
        default=None, validation_alias="recall_initiation_date"
    )
    report_date: date | None = Field(default=None, validation_alias="report_date")
    termination_date: date | None = Field(default=None, validation_alias="termination_date")

    @field_validator("initiation_date", "report_date", "termination_date", mode="before")
    @classmethod
    def _parse_dates(cls, v: Any) -> Any:
        return parse_fda_date(v) if isinstance(v, (str, int)) else v

    @property
    def event_date(self) -> date | None:
        return self.report_date or self.initiation_date


def _parse_rating(v: Any) -> int | None:
    """CMS rating: '1'..'5' or 'Not Available' -> int or None."""
    if v is None:
        return None
    text = str(v).strip()
    return int(text) if text.isdigit() and 1 <= int(text) <= 5 else None


class HospitalRaw(_Base):
    """One CMS Hospital General Information row (datastore or CSV flavour)."""

    facility_id: str | None = Field(
        default=None, validation_alias=AliasChoices("Facility ID", "facility_id", "FacilityId")
    )
    facility_name: str | None = Field(
        default=None,
        validation_alias=AliasChoices("Facility Name", "facility_name", "FacilityName"),
    )
    address: str | None = Field(
        default=None, validation_alias=AliasChoices("Address", "address")
    )
    city: str | None = Field(default=None, validation_alias=AliasChoices("City", "city"))
    state: str | None = Field(default=None, validation_alias=AliasChoices("State", "state"))
    zip_code: str | None = Field(
        default=None, validation_alias=AliasChoices("ZIP Code", "zip_code", "ZipCode")
    )
    county: str | None = Field(
        default=None, validation_alias=AliasChoices("County/Parish", "county", "County")
    )
    hospital_type: str | None = Field(
        default=None, validation_alias=AliasChoices("Hospital Type", "hospital_type")
    )
    hospital_owner: str | None = Field(
        default=None, validation_alias=AliasChoices("Hospital Ownership", "hospital_owner")
    )
    emergency_service: str | None = Field(
        default=None,
        validation_alias=AliasChoices("Emergency Services", "emergency_service"),
    )
    overall_rating: int | None = Field(
        default=None,
        validation_alias=AliasChoices("Hospital overall rating", "overall_rating"),
    )

    @field_validator("overall_rating", mode="before")
    @classmethod
    def _rating(cls, v: Any) -> Any:
        return _parse_rating(v)

    @field_validator("state", mode="before")
    @classmethod
    def _state(cls, v: Any) -> Any:
        return str(v).strip().upper() if v else v
