from fastapi import FastAPI, Query
from faker import Faker
from datetime import datetime, timedelta
import random

app = FastAPI(title="Mock E-commerce API")

fake = Faker("pt_BR")
Faker.seed(42)
random.seed(42)

CATEGORIES = ["Eletrônicos", "Moda", "Casa e Decoração", "Esporte", "Beleza", "Livros"]

PRODUCTS = []
for i in range(1, 51):
    cost = round(random.uniform(10, 300), 2)
    PRODUCTS.append({
        "product_id": i,
        "product_name": fake.unique.catch_phrase(),
        "category": random.choice(CATEGORIES),
        "price": round(cost * random.uniform(1.3, 2.5), 2),
        "cost": cost,
    })

ACQUISITION_CHANNELS = ["organic", "paid_social", "paid_search", "email", "referral"]

CUSTOMERS = []
for i in range(1, 301):
    signup_date = fake.date_between(start_date="-18M", end_date="-1d")
    CUSTOMERS.append({
        "customer_id": i,
        "name": fake.name(),
        "email": fake.unique.email(),
        "city": fake.city(),
        "state": fake.estado_sigla(),
        "signup_date": signup_date.isoformat(),
        "acquisition_channel": random.choice(ACQUISITION_CHANNELS),
    })


def generate_orders_for_date(target_date: datetime.date):
    rng = random.Random(target_date.isoformat())
    n_orders = rng.randint(15, 40)
    orders = []
    for _ in range(n_orders):
        customer = rng.choice(CUSTOMERS)
        product = rng.choice(PRODUCTS)
        quantity = rng.randint(1, 5)
        status = rng.choices(
            ["completed", "cancelled", "pending"],
            weights=[0.85, 0.08, 0.07],
        )[0]
        order_time = datetime.combine(target_date, datetime.min.time()) + timedelta(seconds=rng.randint(0, 86399))
        orders.append({
            "order_id": f"{target_date.isoformat()}-{rng.randint(100000,999999)}",
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "quantity": quantity,
            "unit_price": product["price"],
            "total_amount": round(product["price"] * quantity, 2),
            "status": status,
            "order_date": order_time.isoformat(),
        })
    return orders


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/products")
def get_products():
    return PRODUCTS


@app.get("/customers")
def get_customers(signup_date: str | None = Query(default=None)):
    if signup_date:
        return [c for c in CUSTOMERS if c["signup_date"] == signup_date]
    return CUSTOMERS


@app.get("/orders")
def get_orders(date: str = Query(...)):
    target_date = datetime.strptime(date, "%Y-%m-%d").date()
    return generate_orders_for_date(target_date)
