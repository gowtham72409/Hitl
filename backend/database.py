"""
database.py — SQLAlchemy ORM models + DB setup
"""
import uuid
from datetime import datetime
from sqlalchemy import create_engine, Column, String, Text, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker
import os
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:242002@localhost:5432/hitl")

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine, autoflush=False)
Base = declarative_base()


# ── ORM Model ────────────────────────────────────────
class Message(Base):
    __tablename__ = "messages"

    id            = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    session_id    = Column(String, nullable=False)
    user_message  = Column(Text,   nullable=False)
    ai_draft      = Column(Text)
    final_response= Column(Text)
    # status: "pending" | "approved" | "rejected" | "auto"
    status        = Column(String, default="pending")
    reviewer_note = Column(Text, default="")
    created_at    = Column(DateTime, default=datetime.utcnow)


# Create table if it doesn't exist
Base.metadata.create_all(engine)


# Helper: get a DB session
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
