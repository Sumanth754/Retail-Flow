"""Generates realistic sample retail data for the RetailFlow pipeline."""
import csv
import json
import random
from pathlib import Path
from datetime import datetime, timedelta
from typing import List, Dict

random.seed(42)

BASE_DIR = Path(__file__).resolve().parent.parent
SAMPLE_DIR = BASE_DIR / "data" / "sample"
SAMPLE_DIR.mkdir(parents=True, exist_ok=True)

CUSTOMERS = [
    "Alice Johnson", "Bob Smith", "Charlie Brown", "Diana Prince",
    "Eve Davis", "Frank Miller", "Grace Lee", "Henry Wilson",
    "Ivy Chen", "Jack Taylor", "Karen White", "Leo Martinez",
    "Mia Anderson", "Noah Thomas", "Olivia Garcia", "Peter Robinson",
    "Quinn Harris", "Rachel Clark", "Sam Lewis", "Tina Walker",
]
CITIES = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix",
          "Philadelphia", "San Antonio", "San Diego", "Dallas", "Austin"]
CATEGORIES = ["Electronics", "Clothing", "Home & Kitchen", "Books", "Sports",
              "Beauty", "Toys", "Groceries", "Automotive", "Health"]
PRODUCTS = {
    "Electronics": ["Smartphone", "Laptop", "Headphones", "Tablet", "Smartwatch", "Camera", "Speaker", "Monitor"],
    "Clothing": ["T-Shirt", "Jeans", "Jacket", "Dress", "Sneakers", "Sweater", "Shorts", "Coat"],
    "Home & Kitchen": ["Coffee Maker", "Blender", "Cookware Set", "Vacuum", "Air Fryer", "Knife Set"],
    "Books": ["Fiction Novel", "Science Book", "History Book", "Cookbook", "Self-Help Book"],
    "Sports": ["Yoga Mat", "Dumbbells", "Bicycle", "Tennis Racket", "Water Bottle"],
    "Beauty": ["Shampoo", "Moisturizer", "Perfume", "Lipstick", "Face Mask"],
    "Toys": ["Lego Set", "Board Game", "Action Figure", "Puzzle", "Stuffed Animal"],
    "Groceries": ["Organic Milk", "Bread", "Eggs", "Coffee Beans", "Almonds"],
    "Automotive": ["Car Wax", "Tire Gauge", "Phone Mount", "Seat Cover"],
    "Health": ["Vitamins", "Protein Powder", "First Aid Kit", "Essential Oils"],
}


def random_date(start_year=2023, end_year=2025) -> str:
    start = datetime(start_year, 1, 1)
    end = datetime(end_year, 12, 31)
    delta = end - start
    random_days = random.randint(0, delta.days)
    rnd = start + timedelta(days=random_days, hours=random.randint(0, 23), minutes=random.randint(0, 59))
    return rnd.strftime("%Y-%m-%d %H:%M:%S")


def generate_customers(n: int = 500) -> List[Dict]:
    customers = []
    for i in range(1, n + 1):
        name = random.choice(CUSTOMERS) + f" #{i}"
        email = name.lower().replace(" ", ".").replace("#", "") + "@email.com"
        customers.append({
            "customer_id": i,
            "full_name": name,
            "email": email,
            "city": random.choice(CITIES),
            "signup_date": random_date(2022, 2024),
        })
    return customers


def generate_products(n: int = 100) -> List[Dict]:
    products = []
    used_names = set()
    for i in range(1, n + 1):
        cat = random.choice(CATEGORIES)
        base_name = random.choice(PRODUCTS[cat])
        name = base_name
        suffix = 1
        while name in used_names:
            name = f"{base_name} v{suffix}"
            suffix += 1
        used_names.add(name)
        products.append({
            "product_id": i,
            "product_name": name,
            "category": cat,
            "price": round(random.uniform(5.0, 1500.0), 2),
            "stock_quantity": random.randint(0, 500),
            "supplier": random.choice(["TechSupply Co", "GlobalDistributor", "QualityGoods Inc", "PrimeSource"]),
        })
    return products


def generate_orders(customers: List[Dict], products: List[Dict], n: int = 5000) -> List[Dict]:
    orders = []
    for i in range(1, n + 1):
        customer = random.choice(customers)
        product = random.choice(products)
        qty = random.randint(1, 5)
        unit_price = product["price"]
        orders.append({
            "order_id": i,
            "customer_id": customer["customer_id"],
            "product_id": product["product_id"],
            "quantity": qty,
            "unit_price": unit_price,
            "total_amount": round(qty * unit_price, 2),
            "order_date": random_date(2023, 2025),
            "status": random.choices(["Completed", "Pending", "Shipped", "Cancelled"], weights=[0.7, 0.1, 0.15, 0.05])[0],
            "payment_method": random.choice(["Credit Card", "Debit Card", "PayPal", "UPI", "Net Banking"]),
        })
    return orders


def generate_reviews(customers: List[Dict], products: List[Dict], n: int = 3000) -> List[Dict]:
    reviews = []
    for i in range(1, n + 1):
        reviews.append({
            "review_id": i,
            "customer_id": random.choice(customers)["customer_id"],
            "product_id": random.choice(products)["product_id"],
            "rating": random.choices([1, 2, 3, 4, 5], weights=[0.05, 0.1, 0.2, 0.35, 0.3])[0],
            "review_text": random.choice([
                "Great product!", "Good value for money", "Average quality",
                "Not what I expected", "Excellent!", "Fast delivery",
                "Would buy again", "Poor quality", "Highly recommended",
            ]),
            "review_date": random_date(2023, 2025),
        })
    return reviews


def save_csv(data: List[Dict], filename: str):
    path = SAMPLE_DIR / filename
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=data[0].keys())
        writer.writeheader()
        writer.writerows(data)
    print(f"Created: {path} ({len(data)} rows)")


def save_json(data: List[Dict], filename: str):
    path = SAMPLE_DIR / filename
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    print(f"Created: {path} ({len(data)} rows)")


def main():
    print("Generating sample data...")
    customers = generate_customers(500)
    products = generate_products(100)
    orders = generate_orders(customers, products, 5000)
    reviews = generate_reviews(customers, products, 3000)

    save_csv(customers, "customers.csv")
    save_json(products, "products.json")
    save_csv(orders, "orders.csv")
    save_json(reviews, "reviews.json")
    print("Done.")


if __name__ == "__main__":
    main()
