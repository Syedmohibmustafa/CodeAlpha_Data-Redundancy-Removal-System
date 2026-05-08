from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from difflib import SequenceMatcher
from typing import Dict, List, Tuple

from dotenv import load_dotenv
from flask import Flask, redirect, render_template_string, request, url_for
from sqlalchemy import Column, Float, ForeignKey, Integer, String, Text, create_engine, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, declarative_base


CLASS_REDUNDANT = "redundant"
CLASS_FALSE_POSITIVE = "false_positive"
CLASS_UNIQUE = "unique"

Base = declarative_base()


class DataEntry(Base):
    __tablename__ = "data_entries"

    id = Column(Integer, primary_key=True, autoincrement=True)
    full_name = Column(String(255), nullable=False)
    email = Column(String(255), nullable=False)
    phone = Column(String(64), nullable=False)
    source_id = Column(String(255), nullable=True)
    payload = Column(Text, nullable=False)
    fingerprint = Column(String(64), nullable=False, unique=True, index=True)
    created_at = Column(String(64), nullable=False)


class IngestionAudit(Base):
    __tablename__ = "ingestion_audit"

    id = Column(Integer, primary_key=True, autoincrement=True)
    input_payload = Column(Text, nullable=False)
    classification = Column(String(64), nullable=False)
    confidence = Column(Float, nullable=False)
    reason = Column(Text, nullable=False)
    matched_record_id = Column(Integer, ForeignKey("data_entries.id"), nullable=True)
    processed_at = Column(String(64), nullable=False)


@dataclass
class ValidationResult:
    classification: str
    is_verified: bool
    confidence: float
    reason: str
    matched_record_id: int | None = None


class DataRedundancyRemovalSystem:
    """
    Redundancy-aware ingestion system:
    - validates incoming records
    - classifies records as redundant, false positive, or unique
    - appends only unique + verified entries
    """

    def __init__(self, database_url: str = "sqlite:///cloud_data.db") -> None:
        self.database_url = database_url
        self.engine = create_engine(self.database_url, future=True)
        self._create_tables()

    def _create_tables(self) -> None:
        Base.metadata.create_all(self.engine)

    def reset_database(self) -> None:
        Base.metadata.drop_all(self.engine)
        Base.metadata.create_all(self.engine)

    @staticmethod
    def _normalize(value: str) -> str:
        return " ".join(value.strip().lower().split())

    def _normalize_record(self, record: Dict[str, str]) -> Dict[str, str]:
        normalized = {
            "full_name": self._normalize(record.get("full_name", "")),
            "email": self._normalize(record.get("email", "")),
            "phone": "".join(ch for ch in record.get("phone", "") if ch.isdigit()),
            "source_id": self._normalize(record.get("source_id", "")),
        }
        return normalized

    @staticmethod
    def _seq_similarity(a: str, b: str) -> float:
        if not a and not b:
            return 1.0
        if not a or not b:
            return 0.0
        return SequenceMatcher(None, a, b).ratio()

    def _fingerprint(self, record: Dict[str, str]) -> str:
        key = f"{record['full_name']}|{record['email']}|{record['phone']}"
        return hashlib.sha256(key.encode("utf-8")).hexdigest()

    def _fetch_existing_records(self, session: Session) -> List[DataEntry]:
        return session.execute(select(DataEntry)).scalars().all()

    def _record_quality_valid(self, record: Dict[str, str]) -> Tuple[bool, str]:
        required_fields = ["full_name", "email", "phone"]
        for field in required_fields:
            if not record.get(field):
                return False, f"Missing required field: {field}"
        if "@" not in record["email"] or "." not in record["email"]:
            return False, "Invalid email format"
        if len(record["phone"]) < 8:
            return False, "Invalid phone number format"
        return True, "Record format is valid"

    def classify_record(self, new_record: Dict[str, str]) -> ValidationResult:
        normalized = self._normalize_record(new_record)
        is_valid, quality_reason = self._record_quality_valid(normalized)
        if not is_valid:
            return ValidationResult(
                classification=CLASS_FALSE_POSITIVE,
                is_verified=False,
                confidence=1.0,
                reason=quality_reason,
            )

        new_fp = self._fingerprint(normalized)
        with Session(self.engine) as session:
            existing = self._fetch_existing_records(session)

            for row in existing:
                if row.fingerprint == new_fp:
                    return ValidationResult(
                        classification=CLASS_REDUNDANT,
                        is_verified=True,
                        confidence=1.0,
                        reason="Exact fingerprint match found",
                        matched_record_id=row.id,
                    )

            duplicate_threshold = 0.90
            review_threshold = 0.75
            best_score = 0.0
            best_match_id = None

            for row in existing:
                name_score = self._seq_similarity(normalized["full_name"], row.full_name)
                email_score = self._seq_similarity(normalized["email"], row.email)
                phone_score = self._seq_similarity(normalized["phone"], row.phone)
                combined_score = (0.45 * name_score) + (0.35 * email_score) + (0.20 * phone_score)

                if combined_score > best_score:
                    best_score = combined_score
                    best_match_id = row.id

                if combined_score >= duplicate_threshold:
                    return ValidationResult(
                        classification=CLASS_REDUNDANT,
                        is_verified=True,
                        confidence=combined_score,
                        reason="High similarity with existing record",
                        matched_record_id=row.id,
                    )

            if best_score >= review_threshold:
                return ValidationResult(
                    classification=CLASS_FALSE_POSITIVE,
                    is_verified=True,
                    confidence=best_score,
                    reason="Potential duplicate candidate but below strict duplicate threshold",
                    matched_record_id=best_match_id,
                )

            return ValidationResult(
                classification=CLASS_UNIQUE,
                is_verified=True,
                confidence=1.0 - best_score,
                reason="No duplicate candidates above review threshold",
            )

    def ingest_record(self, new_record: Dict[str, str]) -> ValidationResult:
        result = self.classify_record(new_record)
        normalized = self._normalize_record(new_record)

        with Session(self.engine) as session:
            session.add(
                IngestionAudit(
                    input_payload=json.dumps(new_record, sort_keys=True),
                    classification=result.classification,
                    confidence=result.confidence,
                    reason=result.reason,
                    matched_record_id=result.matched_record_id,
                    processed_at=datetime.now(timezone.utc).isoformat(),
                )
            )

            if result.classification == CLASS_UNIQUE and result.is_verified:
                fp = self._fingerprint(normalized)
                session.add(
                    DataEntry(
                        full_name=normalized["full_name"],
                        email=normalized["email"],
                        phone=normalized["phone"],
                        source_id=normalized["source_id"],
                        payload=json.dumps(new_record, sort_keys=True),
                        fingerprint=fp,
                        created_at=datetime.now(timezone.utc).isoformat(),
                    )
                )

            try:
                session.commit()
            except IntegrityError:
                session.rollback()
                # If a race condition inserts same fingerprint first, treat this as redundant.
                return ValidationResult(
                    classification=CLASS_REDUNDANT,
                    is_verified=True,
                    confidence=1.0,
                    reason="Duplicate prevented by unique fingerprint constraint",
                )
        return result

    def stats(self) -> Dict[str, int]:
        with Session(self.engine) as session:
            unique_entries = session.query(DataEntry).count()
            ingestion_events = session.query(IngestionAudit).count()
            return {
                "unique_entries": unique_entries,
                "ingestion_events": ingestion_events,
            }

    def close(self) -> None:
        self.engine.dispose()


def run_demo(database_url: str) -> None:
    system = DataRedundancyRemovalSystem(database_url)

    sample_data = [
        {
            "full_name": "Alice Johnson",
            "email": "alice@demo.com",
            "phone": "+1 555-0101",
            "source_id": "crm-A",
        },
        {
            "full_name": "Alice Johnson",
            "email": "alice@demo.com",
            "phone": "+1 555-0101",
            "source_id": "crm-B",
        },
        {
            "full_name": "Alicia Johnson",
            "email": "alice@demo.com",
            "phone": "+1 555-0101",
            "source_id": "crm-C",
        },
        {
            "full_name": "Bob Stone",
            "email": "bobdemo.com",
            "phone": "551",
            "source_id": "crm-D",
        },
    ]

    for item in sample_data:
        verdict = system.ingest_record(item)
        print(
            f"{item['full_name']}: {verdict.classification} "
            f"(verified={verdict.is_verified}, confidence={verdict.confidence:.2f}) - {verdict.reason}"
        )

    print("Stats:", system.stats())
    system.close()


def run_csv_import(database_url: str, csv_path: str) -> None:
    system = DataRedundancyRemovalSystem(database_url)
    counts = {CLASS_UNIQUE: 0, CLASS_REDUNDANT: 0, CLASS_FALSE_POSITIVE: 0}

    try:
        with open(csv_path, newline="", encoding="utf-8") as handle:
            reader = csv.DictReader(handle)
            required = {"full_name", "email", "phone"}
            if not required.issubset(set(reader.fieldnames or [])):
                raise ValueError("CSV must contain headers: full_name,email,phone (source_id optional)")

            for row in reader:
                record = {
                    "full_name": row.get("full_name", ""),
                    "email": row.get("email", ""),
                    "phone": row.get("phone", ""),
                    "source_id": row.get("source_id", ""),
                }
                verdict = system.ingest_record(record)
                counts[verdict.classification] += 1
                print(
                    f"{record['full_name']}: {verdict.classification} "
                    f"(verified={verdict.is_verified}, confidence={verdict.confidence:.2f}) - {verdict.reason}"
                )

        print("\nCSV import summary:")
        print(counts)
        print("Current stats:", system.stats())
    finally:
        system.close()


def run_cli(database_url: str) -> None:
    system = DataRedundancyRemovalSystem(database_url)

    print("Data Redundancy Removal System - CLI")
    print("Enter records to validate and ingest. Type 'q' to quit.")

    try:
        while True:
            full_name = input("\nFull name (or 'q' to quit): ").strip()
            if full_name.lower() in {"q", "quit", "exit"}:
                break

            email = input("Email: ").strip()
            phone = input("Phone: ").strip()
            source_id = input("Source ID (optional): ").strip()

            record = {
                "full_name": full_name,
                "email": email,
                "phone": phone,
                "source_id": source_id,
            }

            verdict = system.ingest_record(record)
            print(
                "Result: "
                f"{verdict.classification} "
                f"(verified={verdict.is_verified}, confidence={verdict.confidence:.2f})"
            )
            print(f"Reason: {verdict.reason}")
            if verdict.matched_record_id is not None:
                print(f"Matched record id: {verdict.matched_record_id}")
            print("Current stats:", system.stats())
    finally:
        system.close()


def run_web_ui(database_url: str, host: str, port: int) -> None:
    system = DataRedundancyRemovalSystem(database_url)
    app = Flask(__name__)

    template = """
    <!doctype html>
    <html>
    <head>
      <title>Data Redundancy Removal System</title>
      <style>
        body { font-family: Arial, sans-serif; margin: 2rem; max-width: 760px; }
        .card { border: 1px solid #ddd; border-radius: 8px; padding: 1rem; margin-top: 1rem; }
        input { width: 100%; margin: 0.25rem 0 0.75rem; padding: 0.5rem; box-sizing: border-box; }
        button { padding: 0.5rem 0.8rem; }
      </style>
    </head>
    <body>
      <h2>Data Redundancy Removal System</h2>
      <p>Database URL in use: <code>{{ database_url }}</code></p>
      <form method="post" action="{{ url_for('ingest') }}">
        <label>Full Name</label>
        <input name="full_name" required />
        <label>Email</label>
        <input name="email" required />
        <label>Phone</label>
        <input name="phone" required />
        <label>Source ID (optional)</label>
        <input name="source_id" />
        <button type="submit">Validate + Ingest</button>
      </form>

      <div class="card">
        <strong>Current Stats:</strong>
        <pre>{{ stats }}</pre>
      </div>

      {% if result %}
      <div class="card">
        <strong>Result</strong>
        <pre>{{ result }}</pre>
      </div>
      {% endif %}
    </body>
    </html>
    """

    @app.get("/")
    def home() -> str:
        return render_template_string(
            template,
            result=None,
            stats=system.stats(),
            database_url=database_url,
        )

    @app.post("/ingest")
    def ingest() -> str:
        record = {
            "full_name": request.form.get("full_name", ""),
            "email": request.form.get("email", ""),
            "phone": request.form.get("phone", ""),
            "source_id": request.form.get("source_id", ""),
        }
        verdict = system.ingest_record(record)
        result = {
            "classification": verdict.classification,
            "verified": verdict.is_verified,
            "confidence": round(verdict.confidence, 4),
            "reason": verdict.reason,
            "matched_record_id": verdict.matched_record_id,
        }
        return render_template_string(
            template,
            result=result,
            stats=system.stats(),
            database_url=database_url,
        )

    @app.get("/health")
    def health() -> tuple[dict, int]:
        return {"status": "ok", "stats": system.stats()}, 200

    try:
        app.run(host=host, port=port, debug=False)
    finally:
        system.close()


def main() -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(
        description="Data Redundancy Removal System"
    )
    parser.add_argument(
        "--cli",
        action="store_true",
        help="Run interactive CLI input flow",
    )
    parser.add_argument(
        "--csv",
        help="CSV file path for bulk import (headers: full_name,email,phone,source_id)",
    )
    parser.add_argument(
        "--web",
        action="store_true",
        help="Run simple web UI for realtime ingestion",
    )
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Host for web UI server",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=5000,
        help="Port for web UI server",
    )
    parser.add_argument(
        "--reset-db",
        action="store_true",
        help="Drop and recreate all tables before running selected mode",
    )
    parser.add_argument(
        "--database-url",
        default=os.getenv("DATABASE_URL", "sqlite:///cloud_data.db"),
        help=(
            "SQLAlchemy database URL. "
            "Examples: sqlite:///cloud_data.db, "
            "postgresql+psycopg2://user:pass@host:5432/dbname, "
            "mysql+pymysql://user:pass@host:3306/dbname"
        ),
    )
    args = parser.parse_args()

    if args.reset_db:
        reset_system = DataRedundancyRemovalSystem(args.database_url)
        reset_system.reset_database()
        reset_system.close()
        print("Database reset complete.")

    if args.web:
        run_web_ui(args.database_url, args.host, args.port)
    elif args.csv:
        run_csv_import(args.database_url, args.csv)
    elif args.cli:
        run_cli(args.database_url)
    else:
        run_demo(args.database_url)


if __name__ == "__main__":
    main()
