from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.endpoints.add_message import router, queue_client

import uvicorn


@asynccontextmanager
async def lifespan(app: FastAPI):
    await queue_client.connect()

    yield

    await queue_client.close()


app = FastAPI(
    title="Queue Service",
    lifespan=lifespan,
)

app.include_router(router)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)