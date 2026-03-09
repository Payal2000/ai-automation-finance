"""FastAPI application factory."""
from fastapi import FastAPI

from src.api.routes.health import router as health_router
from src.api.routes.review import router as review_router


def create_app(graph_runner) -> FastAPI:
    app = FastAPI(
        title="Fraud & AML Detection API",
        description="Human-in-the-loop review endpoint for CRITICAL fraud/AML cases",
        version="1.0.0",
    )

    # Attach graph runner to app state (accessed via Depends in routes)
    app.state.graph_runner = graph_runner

    app.include_router(health_router)
    app.include_router(review_router, prefix="/api/v1")

    return app
