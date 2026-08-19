"""
CLI runner for triggering pipeline runs, testing schema resilience, and checking pipeline health.
"""
import argparse
import asyncio
import json
import logging
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from app.database import init_db, SessionLocal, JobDB, IngestionRunDB, DeadLetterDB
from app.models.schema import JobSource
from app.pipeline.runner import PipelineRunner
from app.pipeline.client import ResilientHTTPClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
console = Console()


async def run_pipeline(source_str: str, max_pages: int, inject_drift: bool):
    init_db()
    source = JobSource(source_str)
    db = SessionLocal()
    try:
        runner = PipelineRunner(db)
        console.print(f"[bold cyan]🚀 Starting pipeline run for source:[/bold cyan] [green]{source.value}[/green]")
        report = await runner.execute_run(
            source=source,
            max_pages=max_pages,
            inject_sandbox_drift=inject_drift,
        )
        
        table = Table(title=f"Run Summary ({report.run_id})")
        table.add_column("Metric", style="cyan", no_wrap=True)
        table.add_column("Value", style="magenta")
        table.add_row("Status", str(report.status.value))
        table.add_row("Duration", f"{report.duration_seconds}s")
        table.add_row("Items Fetched", str(report.items_fetched))
        table.add_row("Items Valid", str(report.items_valid))
        table.add_row("Items Persisted (New)", str(report.items_persisted))
        table.add_row("Items Duplicates (Skipped/Updated)", str(report.items_duplicates))
        table.add_row("Items Invalid (Sent to DLQ)", str(report.items_invalid))
        table.add_row("Schema Drift Flagged", str(report.schema_drift_detected))
        table.add_row("Drift Score", f"{report.drift_score_percent}%")
        if report.error_message:
            table.add_row("Error", str(report.error_message))
        
        console.print(table)
    finally:
        db.close()


def show_status():
    init_db()
    db = SessionLocal()
    try:
        total_jobs = db.query(JobDB).count()
        total_runs = db.query(IngestionRunDB).count()
        total_dlq = db.query(DeadLetterDB).count()

        console.print(Panel(
            f"[bold green]Total Canonical Jobs Stored:[/bold green] {total_jobs}\n"
            f"[bold cyan]Total Ingestion Runs Executed:[/bold cyan] {total_runs}\n"
            f"[bold yellow]Dead-Letter Queue Items:[/bold yellow] {total_dlq}",
            title="📊 Pipeline Database Overview",
        ))

        recent_runs = db.query(IngestionRunDB).order_by(IngestionRunDB.start_time.desc()).limit(5).all()
        if recent_runs:
            table = Table(title="Recent Ingestion Runs")
            table.add_column("Run ID", style="cyan")
            table.add_column("Source", style="blue")
            table.add_column("Status", style="green")
            table.add_column("Fetched", justify="right")
            table.add_column("Persisted", justify="right")
            table.add_column("Dupes", justify="right")
            table.add_column("Invalid", justify="right")
            table.add_column("Drift %", justify="right")

            for r in recent_runs:
                table.add_row(
                    r.run_id,
                    r.source,
                    r.status,
                    str(r.items_fetched),
                    str(r.items_persisted),
                    str(r.items_duplicates),
                    str(r.items_invalid),
                    f"{r.drift_score_percent}%",
                )
            console.print(table)
    finally:
        db.close()


def show_dlq():
    init_db()
    db = SessionLocal()
    try:
        records = db.query(DeadLetterDB).order_by(DeadLetterDB.created_at.desc()).limit(10).all()
        if not records:
            console.print("[green]Dead-letter queue is empty! No rejected payloads.[/green]")
            return

        table = Table(title="Dead-Letter Queue (Latest 10 entries)")
        table.add_column("ID", style="cyan", width=6)
        table.add_column("Source", style="blue")
        table.add_column("Rejection Reason", style="red")
        table.add_column("Payload Sample", style="yellow")

        for rec in records:
            snippet = rec.raw_payload[:80] + "..." if len(rec.raw_payload) > 80 else rec.raw_payload
            table.add_row(str(rec.id), rec.source, rec.rejection_reason, snippet)
        console.print(table)
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser(description="Resilient Indian Job Listing Ingestion Pipeline CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # Run command
    run_parser = subparsers.add_parser("run", help="Run ingestion pipeline for a source")
    run_parser.add_argument("--source", choices=[s.value for s in JobSource], default="india_jobs", help="Source to scrape/ingest (default: india_jobs)")
    run_parser.add_argument("--pages", type=int, default=2, help="Max pages to ingest")
    run_parser.add_argument("--inject-drift", action="store_true", help="Inject simulated schema drift (sandbox only)")

    # Status command
    subparsers.add_parser("status", help="Show database metrics and recent runs")

    # DLQ command
    subparsers.add_parser("dlq", help="Show items in Dead-Letter Queue")

    args = parser.parse_args()

    if args.command == "run":
        asyncio.run(run_pipeline(args.source, args.pages, args.inject_drift))
    elif args.command == "status":
        show_status()
    elif args.command == "dlq":
        show_dlq()


if __name__ == "__main__":
    main()
