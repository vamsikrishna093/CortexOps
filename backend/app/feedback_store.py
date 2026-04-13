from __future__ import annotations

from datetime import datetime, timezone

from pgvector.sqlalchemy import Vector
from sqlalchemy import JSON, DateTime, ForeignKey, Integer, String, Text, create_engine, func, select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, sessionmaker

from .models import FeedbackMatch, FeedbackRecord, FeedbackSubmission
from .vector_store import OllamaVectorStore


class Base(DeclarativeBase):
    pass


class FeedbackEventORM(Base):
    __tablename__ = "feedback_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    service: Mapped[str] = mapped_column(String(255), nullable=False)
    action_taken: Mapped[str] = mapped_column(String(255), nullable=False)
    llm_summary: Mapped[str] = mapped_column(Text, nullable=False)
    root_cause: Mapped[str | None] = mapped_column(Text)
    operator_feedback: Mapped[str | None] = mapped_column(Text)
    metadata_json: Mapped[dict] = mapped_column("metadata", JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    vector_rows: Mapped[list["VectorFeedbackORM"]] = relationship(back_populates="feedback")


class VectorFeedbackORM(Base):
    __tablename__ = "vector_feedback"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    feedback_id: Mapped[int] = mapped_column(ForeignKey("feedback_events.id"), nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    embedding: Mapped[list[float]] = mapped_column(Vector(), nullable=False)
    metadata_json: Mapped[dict] = mapped_column("metadata", JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    feedback: Mapped[FeedbackEventORM] = relationship(back_populates="vector_rows")


class FeedbackRepository:
    def __init__(self, postgres_url: str, enabled: bool, vector_store: OllamaVectorStore) -> None:
        self.enabled = enabled
        self.vector_store = vector_store
        self.engine = create_engine(postgres_url, future=True, pool_pre_ping=True) if enabled else None
        self.session_factory = sessionmaker(bind=self.engine, future=True) if self.engine else None
        self.ready = False

    def initialize(self) -> None:
        if not self.engine:
            self.ready = False
            return
        try:
            with self.engine.begin() as connection:
                connection.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
                self._migrate_vector_feedback_embedding(connection)
            Base.metadata.create_all(self.engine)
            self.ready = True
        except SQLAlchemyError:
            self.ready = False

    def _migrate_vector_feedback_embedding(self, connection) -> None:
        embedding_type = connection.execute(
            text(
                """
                SELECT data_type
                FROM information_schema.columns
                WHERE table_name = 'vector_feedback'
                  AND column_name = 'embedding'
                """
            )
        ).scalar_one_or_none()

        if embedding_type not in {"json", "jsonb"}:
            return

        connection.execute(
            text(
                """
                ALTER TABLE vector_feedback
                ALTER COLUMN embedding TYPE vector
                USING embedding::text::vector
                """
            )
        )

    def save_feedback(self, submission: FeedbackSubmission) -> FeedbackRecord:
        if not self.session_factory or not self.ready:
            raise RuntimeError("Feedback repository is not available")

        embedding = self.vector_store.embed_text(
            " ".join(
                part
                for part in [submission.llm_summary, submission.root_cause or "", submission.operator_feedback or ""]
                if part
            )
        )

        with self.session_factory() as session:
            feedback = FeedbackEventORM(
                service=submission.service,
                action_taken=submission.action_taken,
                llm_summary=submission.llm_summary,
                root_cause=submission.root_cause,
                operator_feedback=submission.operator_feedback,
                metadata_json=submission.metadata,
            )
            session.add(feedback)
            session.flush()

            vector_row = VectorFeedbackORM(
                feedback_id=feedback.id,
                content=submission.llm_summary,
                embedding=embedding,
                metadata_json=submission.metadata,
            )
            session.add(vector_row)
            session.commit()
            session.refresh(feedback)

            return FeedbackRecord(
                id=feedback.id,
                service=feedback.service,
                action_taken=feedback.action_taken,
                llm_summary=feedback.llm_summary,
                root_cause=feedback.root_cause,
                operator_feedback=feedback.operator_feedback,
                metadata=feedback.metadata_json,
                embedding=embedding,
                created_at=feedback.created_at,
            )

    def find_similar_feedback(self, query: str, limit: int = 5) -> list[FeedbackMatch]:
        if not self.session_factory or not self.ready:
            raise RuntimeError("Feedback repository is not available")

        embedding = self.vector_store.embed_text(query)

        with self.session_factory() as session:
            similarity_distance = VectorFeedbackORM.embedding.cosine_distance(embedding)
            statement = (
                select(FeedbackEventORM, similarity_distance.label("distance"))
                .join(VectorFeedbackORM, VectorFeedbackORM.feedback_id == FeedbackEventORM.id)
                .where(func.vector_dims(VectorFeedbackORM.embedding) == len(embedding))
                .order_by(similarity_distance)
                .limit(limit)
            )
            rows = session.execute(statement).all()

        matches: list[FeedbackMatch] = []
        for feedback, distance in rows:
            safe_distance = float(distance) if distance is not None else 1.0
            matches.append(
                FeedbackMatch(
                    feedback_id=feedback.id,
                    service=feedback.service,
                    action_taken=feedback.action_taken,
                    llm_summary=feedback.llm_summary,
                    root_cause=feedback.root_cause,
                    operator_feedback=feedback.operator_feedback,
                    metadata=feedback.metadata_json,
                    similarity_score=max(0.0, 1.0 - safe_distance),
                    created_at=feedback.created_at,
                )
            )
        return matches