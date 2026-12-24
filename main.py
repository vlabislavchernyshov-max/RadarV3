from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
import asyncpg
from typing import List, Dict, Any, Optional
import json

app = FastAPI(title="Radar ZP API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

DATABASE_URL = "postgresql://postgres:vlad20133005095@127.0.0.1:5432/radar_db"


class TargetCreate(BaseModel):
    target_type: str = Field(..., min_length=1, max_length=64)
    description: Optional[str] = None
    source_channel: Optional[str] = "manual"
    status: Optional[str] = "active"
    location_name: Optional[str] = None
    location_id: Optional[int] = None
    lat: Optional[float] = Field(None, ge=-90, le=90)   # широта (~47.x)
    lon: Optional[float] = Field(None, ge=-180, le=180) # долгота (~35.x)


def parse_geom(geom: Any) -> Any:
    if isinstance(geom, str):
        return json.loads(geom)
    return geom


def format_target_row(
    row: asyncpg.Record,
    fallback_location_name: Optional[str] = None,
) -> Dict[str, Any]:
    loc_name = (
        row["location_name"]
        if "location_name" in row.keys()
        else fallback_location_name
    )
    return {
        "id": row["id"],
        "target_type": row["target_type"],
        "description": row["description"],
        "source_channel": row["source_channel"],
        "location_id": row["location_id"],
        "location_name": loc_name,
        "status": row["status"],
        "geometry": parse_geom(row["geometry"]),
        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
        "updated_at": row["updated_at"].isoformat() if row["updated_at"] else None,
    }


async def get_db_pool():
    return await asyncpg.create_pool(DATABASE_URL, ssl=False)


@app.on_event("startup")
async def startup_event():
    app.state.pool = await get_db_pool()


@app.on_event("shutdown")
async def shutdown_event():
    await app.state.pool.close()


@app.get("/locations", response_model=List[Dict[str, Any]])
async def get_locations():
    async with app.state.pool.acquire() as connection:
        query = """
        SELECT id, name, region,
               ST_AsGeoJSON(geom)::json AS geometry
        FROM locations;
        """
        rows = await connection.fetch(query)
        if not rows:
            raise HTTPException(status_code=404, detail="Locations not found")

        return [
            {
                "id": row["id"],
                "name": row["name"],
                "region": row["region"],
                "geometry": parse_geom(row["geometry"]),
            }
            for row in rows
        ]


@app.get("/targets", response_model=List[Dict[str, Any]])
async def get_targets(status: Optional[str] = None):
    async with app.state.pool.acquire() as connection:
        base_query = """
        SELECT t.id, t.target_type, t.description, t.source_channel,
               t.location_id, l.name AS location_name, t.status,
               ST_AsGeoJSON(t.geom)::json AS geometry,
               t.created_at, t.updated_at
        FROM targets t
        LEFT JOIN locations l ON t.location_id = l.id
        """
        if status:
            rows = await connection.fetch(
                base_query + " WHERE t.status = $1 ORDER BY t.updated_at DESC, t.id DESC;",
                status.strip(),
            )
        else:
            rows = await connection.fetch(
                base_query + " ORDER BY t.updated_at DESC, t.id DESC;"
            )
        return [format_target_row(row) for row in rows]


@app.post("/targets", status_code=201)
async def create_target(payload: TargetCreate):
    if (payload.lat is None) != (payload.lon is None):
        raise HTTPException(
            status_code=400,
            detail="Нужно передать обе координаты: и lat, и lon",
        )

    async with app.state.pool.acquire() as connection:
        try:
            resolved_location_id: Optional[int] = payload.location_id
            resolved_location_name: Optional[str] = (
                payload.location_name.strip() if payload.location_name else None
            )

            if payload.lat is not None and payload.lon is not None:
                lat = payload.lat
                lon = payload.lon
            elif payload.location_id is not None:
                loc_row = await connection.fetchrow(
                    """
                    SELECT id, name,
                           ST_X(geom::geometry) AS lon,
                           ST_Y(geom::geometry) AS lat
                    FROM locations
                    WHERE id = $1;
                    """,
                    payload.location_id,
                )
                if not loc_row:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Локация с id={payload.location_id} не найдена в таблице locations",
                    )
                resolved_location_id = loc_row["id"]
                resolved_location_name = loc_row["name"]
                lon = loc_row["lon"]
                lat = loc_row["lat"]
            elif resolved_location_name:
                loc_row = await connection.fetchrow(
                    """
                    SELECT id, name,
                           ST_X(geom::geometry) AS lon,
                           ST_Y(geom::geometry) AS lat
                    FROM locations
                    WHERE LOWER(TRIM(name)) = LOWER(TRIM($1))
                       OR name ILIKE '%' || $1 || '%'
                    ORDER BY (LOWER(TRIM(name)) = LOWER(TRIM($1))) DESC, LENGTH(name) ASC
                    LIMIT 1;
                    """,
                    resolved_location_name,
                )
                if not loc_row:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Локация '{resolved_location_name}' не найдена в таблице locations",
                    )
                resolved_location_id = loc_row["id"]
                resolved_location_name = loc_row["name"]
                lon = loc_row["lon"]
                lat = loc_row["lat"]
            else:
                raise HTTPException(
                    status_code=400,
                    detail="Укажи location_name, location_id или пару lat и lon",
                )

            # В PostGIS ST_MakePoint всегда принимает (lon, lat) -> [долгота, широта]
            row = await connection.fetchrow(
                """
                INSERT INTO targets (
                    target_type, description, source_channel, location_id,
                    geom, status, created_at, updated_at
                )
                VALUES (
                    $1, $2, $3, $4,
                    ST_SetSRID(ST_MakePoint($5, $6), 4326), $7, NOW(), NOW()
                )
                RETURNING id, target_type, description, source_channel, location_id,
                          status, ST_AsGeoJSON(geom)::json AS geometry,
                          created_at, updated_at;
                """,
                payload.target_type.strip(),
                payload.description.strip() if payload.description else "",
                payload.source_channel.strip() if payload.source_channel else "manual",
                resolved_location_id,
                lon,
                lat,
                payload.status.strip() if payload.status else "active",
            )
        except asyncpg.PostgresError as exc:
            raise HTTPException(status_code=400, detail=f"Ошибка БД: {exc}")

        return format_target_row(row, fallback_location_name=resolved_location_name)


@app.delete("/targets/{target_id}")
async def delete_target(target_id: int):
    async with app.state.pool.acquire() as connection:
        result = await connection.execute("DELETE FROM targets WHERE id = $1;", target_id)
        if result == "DELETE 0":
            raise HTTPException(status_code=404, detail="Цель не найдена")
        return {"deleted_id": target_id}


@app.delete("/targets")
async def clear_targets():
    async with app.state.pool.acquire() as connection:
        result = await connection.execute("DELETE FROM targets;")
        return {"status": "cleared", "result": result}
