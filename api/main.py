"""
RetailFlow REST API

Provides programmatic access to warehouse data:
- GET /api/v1/orders — query fact orders
- GET /api/v1/customers — query customer dimension
- GET /api/v1/products — query product dimension
- GET /api/v1/daily-sales — daily sales aggregates
- GET /api/v1/category-performance — category performance
- POST /api/v1/pipeline/run — trigger full pipeline
- GET /api/v1/pipeline/status — pipeline execution status
- GET /api/v1/summary — dashboard summary
"""
import json
import shutil
import pandas as pd
from pathlib import Path
from datetime import datetime
from typing import Optional, List, Dict
from fastapi import FastAPI, HTTPException, Query, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from config import settings
from config.logging_config import logger

app = FastAPI(
    title="RetailFlow API",
    description="Enterprise Data Engineering Platform - Query API",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

API_PREFIX = "/api/v1"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load_parquet(name: str) -> pd.DataFrame:
    path = settings.warehouse_dir / f"{name}.parquet"
    if not path.exists():
        path = settings.staging_dir / f"{name}.parquet"
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"Dataset '{name}' not found")
    return pd.read_parquet(path)


def _to_records(df: pd.DataFrame, limit: int = 100, offset: int = 0) -> dict:
    total = len(df)
    sliced = df.iloc[offset:offset + limit]
    return {
        "total": total,
        "offset": offset,
        "limit": limit,
        "returned": len(sliced),
        "data": json.loads(sliced.to_json(orient="records", date_format="iso")),
    }


# ---------------------------------------------------------------------------
# Data endpoints
# ---------------------------------------------------------------------------


@app.get(f"{API_PREFIX}/orders")
def get_orders(
    limit: int = Query(100, ge=1, le=10000),
    offset: int = Query(0, ge=0),
    status: Optional[str] = None,
    min_amount: Optional[float] = None,
):
    df = _load_parquet("fact_orders")
    if status:
        df = df[df["status"] == status]
    if min_amount:
        df = df[df["total_amount"] >= min_amount]
    return _to_records(df, limit, offset)


@app.get(f"{API_PREFIX}/customers")
def get_customers(limit: int = Query(100, ge=1, le=10000), offset: int = Query(0, ge=0)):
    return _to_records(_load_parquet("dim_customer"), limit, offset)


@app.get(f"{API_PREFIX}/products")
def get_products(
    limit: int = Query(100, ge=1, le=10000),
    offset: int = Query(0, ge=0),
    category: Optional[str] = None,
):
    df = _load_parquet("dim_product")
    if category:
        df = df[df["category"] == category]
    return _to_records(df, limit, offset)


@app.get(f"{API_PREFIX}/daily-sales")
def get_daily_sales(
    limit: int = Query(100, ge=1, le=10000),
    offset: int = Query(0, ge=0),
):
    try:
        return _to_records(_load_parquet("agg_daily_sales"), limit, offset)
    except HTTPException:
        return {"message": "Run the pipeline first to generate daily sales data"}


@app.get(f"{API_PREFIX}/category-performance")
def get_category_performance(
    limit: int = Query(100, ge=1, le=10000),
    offset: int = Query(0, ge=0),
):
    try:
        return _to_records(_load_parquet("agg_category_performance"), limit, offset)
    except HTTPException:
        return {"message": "Run the pipeline first to generate category performance data"}


# ---------------------------------------------------------------------------
# Summary endpoint
# ---------------------------------------------------------------------------


@app.get(f"{API_PREFIX}/summary")
def get_summary():
    result = {"timestamp": datetime.utcnow().isoformat(), "datasets": {}}
    for name in ["fact_orders", "dim_customer", "dim_product", "agg_daily_sales", "agg_category_performance"]:
        try:
            df = _load_parquet(name)
            result["datasets"][name] = {"rows": len(df), "columns": list(df.columns)}
        except HTTPException:
            result["datasets"][name] = {"rows": 0, "columns": []}
    return result


# ---------------------------------------------------------------------------
# Pipeline control
# ---------------------------------------------------------------------------


@app.post(f"{API_PREFIX}/pipeline/run")
def run_pipeline():
    try:
        from ingestion.orchestrator import IngestionOrchestrator
        from warehouse.dimensions import DimensionBuilder
        from warehouse.facts import FactBuilder

        orchestrator = IngestionOrchestrator()
        data = orchestrator.ingest_all(copy_to_raw=True)
        builder = DimensionBuilder()
        fact_builder = FactBuilder()
        dim_cust = builder.build_dim_customer(data["customers"])
        dim_prod = builder.build_dim_product(data["products"])
        dim_date = builder.build_dim_date()
        dim_loc = builder.build_dim_location(data["customers"])
        customer_sk_map = dict(zip(dim_cust["customer_id"], dim_cust.index))
        product_sk_map = dict(zip(dim_prod["product_id"], dim_prod.index))
        date_sk_map = dict(zip(dim_date["full_date"].astype(str), dim_date.index))
        fact = fact_builder.build_fact_orders(data["orders"], customer_sk_map, product_sk_map, date_sk_map)
        fact_builder.build_agg_daily_sales(fact, data["orders"])
        fact_builder.build_agg_category_performance(fact, dim_prod)
        return {"status": "success", "message": "Pipeline executed successfully"}
    except Exception as e:
        logger.error("Pipeline failed", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=f"Pipeline failed: {str(e)}")


@app.get(f"{API_PREFIX}/pipeline/status")
def pipeline_status():
    files = ["fact_orders.parquet", "dim_customer.parquet", "dim_product.parquet",
             "dim_date.parquet", "agg_daily_sales.parquet", "agg_category_performance.parquet"]
    status = {}
    for f in files:
        path = settings.warehouse_dir / f
        status[f] = {"exists": path.exists(), "size_kb": round(path.stat().st_size / 1024, 2) if path.exists() else 0}
    return {"warehouse_status": status}


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------


@app.get(f"{API_PREFIX}/health")
def health():
    return {"status": "healthy", "project": settings.project_name, "environment": settings.environment}


# ---------------------------------------------------------------------------
# Upload directory
# ---------------------------------------------------------------------------

UPLOAD_DIR = settings.project_root / "data" / "uploads"
UPLOAD_DIR.mkdir(parents=True, exist_ok=True)

SCHEMA_DEFINITIONS = {
    "customers": {
        "required": ["customer_id", "full_name"],
        "optional": ["email", "city", "signup_date"],
        "target_columns": ["customer_id", "full_name", "email", "city", "signup_date"],
        "description": "Customer information with signup date",
    },
    "orders": {
        "required": ["order_id", "customer_id", "product_id", "total_amount"],
        "optional": ["quantity", "unit_price", "order_date", "status", "payment_method"],
        "target_columns": ["order_id", "customer_id", "product_id", "quantity", "unit_price", "total_amount", "order_date", "status", "payment_method"],
        "description": "Order transactions with amounts and statuses",
    },
    "products": {
        "required": ["product_id", "product_name", "category", "price"],
        "optional": ["stock_quantity", "supplier"],
        "target_columns": ["product_id", "product_name", "category", "price", "stock_quantity", "supplier"],
        "description": "Product catalog with categories and pricing",
    },
    "reviews": {
        "required": ["review_id", "customer_id", "product_id", "rating"],
        "optional": ["review_text", "review_date"],
        "target_columns": ["review_id", "customer_id", "product_id", "rating", "review_text", "review_date"],
        "description": "Customer reviews with ratings",
    },
}


def _auto_detect_dataset_type(columns: List[str]) -> Optional[str]:
    col_lower = {c.lower().replace(" ", "_").replace("-", "_") for c in columns}
    best_match = None
    best_score = 0
    for ds_name, schema in SCHEMA_DEFINITIONS.items():
        targets = set(schema["target_columns"])
        score = len(col_lower & targets)
        if score > best_score:
            best_score = score
            best_match = ds_name
    return best_match if best_score >= 2 else None


def _detect_column_mapping(user_cols: List[str], dataset_type: str) -> Dict[str, str]:
    mapping = {}
    targets = SCHEMA_DEFINITIONS[dataset_type]["target_columns"]
    col_lower_map = {c.lower().replace(" ", "_").replace("-", "_"): c for c in user_cols}
    for target in targets:
        if target in col_lower_map:
            mapping[col_lower_map[target]] = target
        elif target.replace("_", "") in col_lower_map:
            for k, v in col_lower_map.items():
                if k.replace("_", "") == target.replace("_", ""):
                    mapping[v] = target
                    break
    return mapping


@app.post(f"{API_PREFIX}/upload/preview")
async def upload_preview(file: UploadFile = File(...)):
    if not file.filename or not any(file.filename.endswith(ext) for ext in [".csv", ".json"]):
        raise HTTPException(status_code=400, detail="Only CSV and JSON files are accepted")

    save_path = UPLOAD_DIR / file.filename
    with open(save_path, "wb") as f:
        shutil.copyfileobj(file.file, f)

    try:
        if file.filename.endswith(".csv"):
            df = pd.read_csv(save_path)
        else:
            df = pd.read_json(save_path)
    except Exception as e:
        save_path.unlink(missing_ok=True)
        raise HTTPException(status_code=400, detail=f"Failed to parse file: {str(e)}")

    columns = list(df.columns)
    dtypes = {col: str(df[col].dtype) for col in columns}
    preview = json.loads(df.head(10).to_json(orient="records", date_format="iso"))
    detected_type = _auto_detect_dataset_type(columns)
    auto_mapping = _detect_column_mapping(columns, detected_type) if detected_type else {}

    return {
        "filename": file.filename,
        "row_count": len(df),
        "columns": [{"name": c, "dtype": dtypes[c]} for c in columns],
        "preview": preview,
        "detected_dataset_type": detected_type,
        "detected_mapping": auto_mapping,
        "available_datasets": list(SCHEMA_DEFINITIONS.keys()),
        "schema_definitions": {
            k: {"required": v["required"], "optional": v["optional"],
                "target_columns": v["target_columns"], "description": v["description"]}
            for k, v in SCHEMA_DEFINITIONS.items()
        },
    }


@app.post(f"{API_PREFIX}/upload/ingest")
async def upload_ingest(
    filename: str = Form(...),
    dataset_type: str = Form(...),
    mapping: str = Form(...),
):
    if dataset_type not in SCHEMA_DEFINITIONS:
        raise HTTPException(status_code=400, detail=f"Unknown dataset type: {dataset_type}")

    source_path = UPLOAD_DIR / filename
    if not source_path.exists():
        raise HTTPException(status_code=404, detail=f"Uploaded file '{filename}' not found. Upload it first via /upload/preview")

    try:
        column_mapping = json.loads(mapping)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid mapping JSON")

    try:
        if filename.endswith(".csv"):
            df = pd.read_csv(source_path)
        else:
            df = pd.read_json(source_path)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Failed to read file: {str(e)}")

    df = df.rename(columns=column_mapping)
    target_cols = SCHEMA_DEFINITIONS[dataset_type]["target_columns"]
    for col in target_cols:
        if col not in df.columns:
            df[col] = None
    df = df[target_cols]

    sample_path = settings.sample_dir / f"{dataset_type}.csv"
    if sample_path.exists():
        existing = pd.read_csv(sample_path)
        df = pd.concat([existing, df], ignore_index=True)
        df = df.drop_duplicates(subset=[target_cols[0]])

    df.to_csv(sample_path, index=False)
    logger.info("Upload ingested", extra={"dataset": dataset_type, "new_rows": len(df), "file": filename})

    source_path.unlink(missing_ok=True)

    try:
        from ingestion.orchestrator import IngestionOrchestrator
        from warehouse.dimensions import DimensionBuilder
        from warehouse.facts import FactBuilder

        orchestrator = IngestionOrchestrator()
        data = orchestrator.ingest_all(copy_to_raw=True)
        builder = DimensionBuilder()
        fact_builder = FactBuilder()
        dim_cust = builder.build_dim_customer(data["customers"])
        dim_prod = builder.build_dim_product(data["products"])
        dim_date = builder.build_dim_date()
        dim_loc = builder.build_dim_location(data["customers"])
        c_map = dict(zip(dim_cust["customer_id"], dim_cust.index))
        p_map = dict(zip(dim_prod["product_id"], dim_prod.index))
        d_map = dict(zip(dim_date["full_date"].astype(str), dim_date.index))
        fact = fact_builder.build_fact_orders(data["orders"], c_map, p_map, d_map)
        fact_builder.build_agg_daily_sales(fact, data["orders"])
        fact_builder.build_agg_category_performance(fact, dim_prod)

        return {"status": "success", "message": f"Ingested {len(df)} rows into {dataset_type}, warehouse rebuilt"}
    except Exception as e:
        logger.error("Pipeline rebuild failed after upload", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=f"Data saved but pipeline rebuild failed: {str(e)}")


# ---------------------------------------------------------------------------
# Mount static files and serve frontend
# ---------------------------------------------------------------------------

static_dir = Path(__file__).parent / "static"
static_dir.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

templates_dir = Path(__file__).parent / "templates"
templates_dir.mkdir(exist_ok=True)


@app.get("/", response_class=HTMLResponse)
def serve_dashboard():
    html_path = templates_dir / "dashboard.html"
    if html_path.exists():
        return HTMLResponse(content=html_path.read_text(encoding="utf-8"))
    return HTMLResponse("<h1>RetailFlow Dashboard</h1><p>Dashboard template not found.</p>")
