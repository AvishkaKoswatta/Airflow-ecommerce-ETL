import csv
import random
from faker import Faker
from datetime import datetime, timedelta
from tqdm import tqdm

fake = Faker()

# -------------------------
# Configuration
# -------------------------
NUM_USERS = 2000
NUM_TRANSACTIONS = 1000000

# Predefined product names
product_catalog = {
    "Electronics": [
        "iPhone 14", "Samsung Galaxy S23", "Sony Headphones", "Dell XPS Laptop",
        "Apple Watch", "GoPro Hero 11", "Kindle Paperwhite", "JBL Bluetooth Speaker",
        "Canon DSLR Camera", "Logitech MX Master Mouse"
    ],
    "Clothing": [
        "Levi’s Jeans", "Nike Air Zoom Shoes", "Adidas Hoodie", "Puma Sports T-Shirt",
        "Zara Jacket", "H&M Casual Shirt", "Under Armour Shorts", "North Face Coat",
        "Gucci Sunglasses", "Ray-Ban Aviator"
    ],
    "Books": [
        "The Great Gatsby", "Harry Potter and the Sorcerer’s Stone", "To Kill a Mockingbird",
        "1984 by George Orwell", "The Catcher in the Rye", "The Hobbit", "Pride and Prejudice",
        "The Da Vinci Code", "Sapiens: A Brief History of Humankind", "Atomic Habits"
    ],
    "Home": [
        "IKEA Dining Table", "Philips Air Fryer", "Dyson Vacuum Cleaner", "Instant Pot Cooker",
        "Sony 55-inch TV", "Nespresso Coffee Machine", "Electric Kettle", "Rice Cooker",
        "Ceiling Fan", "Memory Foam Mattress"
    ],
    "Sports": [
        "Wilson Tennis Racket", "Spalding Basketball", "Adidas Football", "Yonex Badminton Racket",
        "Gym Dumbbell Set", "Treadmill Machine", "Cricket Bat", "Boxing Gloves",
        "Yoga Mat", "Bicycle Helmet"
    ],
    "Toys": [
        "Lego Star Wars Set", "Barbie Dreamhouse", "Hot Wheels Car Set", "PlayStation 5",
        "Xbox Series X", "Nintendo Switch", "Rubik’s Cube", "Teddy Bear",
        "Remote Control Car", "Puzzle Board Game"
    ]
}

# Flatten product catalog
all_products = []
for cat, names in product_catalog.items():
    for name in names:
        all_products.append((name, cat))

NUM_PRODUCTS = len(all_products)

# Profit margin ranges by category
category_margin_ranges = {
    "Electronics": (0.10, 0.20),  # 10–20%
    "Clothing": (0.30, 0.50),     # 30–50%
    "Books": (0.20, 0.30),        # 20–30%
    "Home": (0.15, 0.25),         # 15–25%
    "Sports": (0.20, 0.35),       # 20–35%
    "Toys": (0.25, 0.40)          # 25–40%
}

# -------------------------
# Generate Users
# -------------------------
users_file = "include/users.csv"
with open(users_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["id", "name", "email", "country", "signup_date"])
    for i in range(1, NUM_USERS + 1):
        writer.writerow([
            i,
            fake.name(),
            fake.email(),
            fake.country(),
            fake.date_between(start_date='-3y', end_date='today')
        ])
print(f"Generated {NUM_USERS} users -> {users_file}")

# -------------------------
# Generate Products
# -------------------------
products_file = "include/products.csv"
products_data = {}  # store product info for transactions

with open(products_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["id", "name", "category", "price", "cost", "profit_margin", "stock"])
    for i, (name, category) in enumerate(all_products, start=1):
        price = round(random.uniform(20, 500), 2)

        # category-specific margin
        min_margin, max_margin = category_margin_ranges[category]
        margin = random.uniform(min_margin, max_margin)

        cost = round(price * (1 - margin), 2)
        profit_margin = round(margin * 100, 2)
        stock = random.randint(10, 1000)

        writer.writerow([i, name, category, price, cost, profit_margin, stock])

        # keep product info for later
        products_data[i] = {
            "name": name,
            "category": category,
            "price": price,
            "cost": cost,
            "stock": stock
        }

print(f"Generated {NUM_PRODUCTS} products -> {products_file}")

# -------------------------
# Generate Transactions
# -------------------------
transactions_file = "include/transactions.csv"
statuses = ["completed", "failed", "refunded"]
payment_methods = ["credit_card", "paypal", "cod"]

start_time = datetime.now()

with open(transactions_file, "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow([
        "id", "user_id", "product_id", "quantity", "price", "cost",
        "total_amount", "total_cost", "profit",
        "payment_method", "status", "created_at", "updated_at", "location"
    ])
    for i in tqdm(range(1, NUM_TRANSACTIONS + 1)):
        user_id = random.randint(1, NUM_USERS)
        product_id = random.randint(1, NUM_PRODUCTS)

        product_price = products_data[product_id]["price"]
        product_cost = products_data[product_id]["cost"]

        quantity = random.randint(1, 5)
        total_amount = round(quantity * product_price, 2)
        total_cost = round(quantity * product_cost, 2)
        profit = round(total_amount - total_cost, 2)

        payment_method = random.choice(payment_methods)
        status = random.choice(statuses)

        created_at = start_time - timedelta(seconds=random.randint(0, 365*24*60*60))
        updated_at = created_at + timedelta(hours=random.randint(0, 48))
        location = fake.country()

        writer.writerow([
            i, user_id, product_id, quantity, product_price, product_cost,
            total_amount, total_cost, profit,
            payment_method, status, created_at, updated_at, location
        ])
print(f"Generated {NUM_TRANSACTIONS} transactions -> {transactions_file}")
