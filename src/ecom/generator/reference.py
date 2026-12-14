"""Static reference data used by the synthetic data generator.

All brand and product names are invented. Prices are in USD.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, timedelta


@dataclass(frozen=True)
class Category:
    name: str
    share: float  # share of the catalogue
    median_price: float
    price_spread: float  # sigma of the log-normal price distribution
    margin: float  # average gross margin
    nouns: tuple[str, ...]
    brands: tuple[str, ...]

    @property
    def log_median(self) -> float:
        return math.log(self.median_price)


CATEGORIES: tuple[Category, ...] = (
    Category(
        "Electronics",
        0.14,
        95.0,
        0.80,
        0.12,
        ("Headphones", "Smartwatch", "Power Bank", "Speaker", "Keyboard", "Webcam"),
        ("Voltix", "Nexora", "Brightcore", "Ampleon", "Kiravo", "Lumetra"),
    ),
    Category(
        "Fashion",
        0.20,
        22.0,
        0.60,
        0.45,
        ("T-Shirt", "Sneakers", "Dress", "Backpack", "Jacket", "Sunglasses"),
        ("Maribel", "Urbanne", "Kofu", "Selvane", "Tamaro", "Ondra"),
    ),
    Category(
        "Home & Kitchen",
        0.14,
        30.0,
        0.70,
        0.35,
        ("Cookware Set", "Air Fryer", "Bedsheet", "Desk Lamp", "Storage Box", "Kettle"),
        ("Hearthly", "Casalto", "Nestwell", "Domora", "Ketri", "Brivo"),
    ),
    Category(
        "Beauty",
        0.12,
        14.0,
        0.50,
        0.55,
        ("Serum", "Sunscreen", "Lipstick", "Cleanser", "Hair Oil", "Face Mask"),
        ("Lumiel", "Sora Skin", "Petalis", "Glowra", "Amaya", "Veloura"),
    ),
    Category(
        "Sports & Outdoors",
        0.08,
        35.0,
        0.70,
        0.30,
        ("Yoga Mat", "Dumbbell", "Tent", "Water Bottle", "Running Shorts", "Bike Light"),
        ("Strivo", "Peakline", "Trailor", "Kinetiq", "Altura", "Mosswood"),
    ),
    Category(
        "Books",
        0.08,
        11.0,
        0.40,
        0.25,
        ("Novel", "Cookbook", "Comic", "Textbook", "Travel Guide", "Notebook"),
        ("Inkwell Press", "Paperlane", "Quillby", "Folio House", "Readmore", "Chapterly"),
    ),
    Category(
        "Toys & Games",
        0.07,
        18.0,
        0.60,
        0.38,
        ("Puzzle", "Building Blocks", "Board Game", "Plush Toy", "RC Car", "Doll"),
        ("Playnest", "Tumbli", "Joyforge", "Wobbo", "Kidora", "Funwell"),
    ),
    Category(
        "Grocery",
        0.10,
        6.0,
        0.50,
        0.18,
        ("Coffee Beans", "Green Tea", "Instant Noodles", "Snack Box", "Olive Oil", "Rice"),
        ("Harvesta", "Goldgrain", "Pantrix", "Freshby", "Mekong Farm", "Orchida"),
    ),
    Category(
        "Health",
        0.04,
        16.0,
        0.50,
        0.40,
        ("Vitamin C", "Protein Powder", "Thermometer", "First Aid Kit", "Omega 3", "Massager"),
        ("Vitalis", "Curaline", "Medora", "Wellspring", "Nutrava", "Pulsio"),
    ),
    Category(
        "Automotive",
        0.03,
        28.0,
        0.80,
        0.28,
        ("Car Charger", "Dash Cam", "Seat Cover", "Tyre Inflator", "Phone Mount", "Wax"),
        ("Motrix", "Roadwise", "Gearon", "Drivo", "Axleon", "Torqo"),
    ),
)

# Marketplace operates in six South-East Asian countries.
COUNTRIES: dict[str, tuple[float, tuple[str, ...]]] = {
    "VN": (0.34, ("Ho Chi Minh City", "Hanoi", "Da Nang", "Hai Phong", "Can Tho")),
    "ID": (0.20, ("Jakarta", "Surabaya", "Bandung", "Medan")),
    "TH": (0.15, ("Bangkok", "Chiang Mai", "Phuket")),
    "PH": (0.12, ("Manila", "Cebu City", "Davao City")),
    "MY": (0.11, ("Kuala Lumpur", "Penang", "Johor Bahru")),
    "SG": (0.08, ("Singapore",)),
}

FIRST_NAMES: tuple[str, ...] = (
    "An",
    "Binh",
    "Chi",
    "Dung",
    "Giang",
    "Hoa",
    "Khanh",
    "Linh",
    "Minh",
    "Nam",
    "Phuong",
    "Quang",
    "Thao",
    "Trang",
    "Tuan",
    "Vy",
    "Putri",
    "Budi",
    "Siti",
    "Agus",
    "Dewi",
    "Rizky",
    "Somchai",
    "Niran",
    "Ploy",
    "Arthit",
    "Kanya",
    "Juan",
    "Maria",
    "Jose",
    "Angel",
    "Paolo",
    "Aisyah",
    "Hafiz",
    "Mei",
    "Wei",
    "Jia",
    "Ravi",
    "Priya",
    "Daniel",
    "Sarah",
    "Kevin",
)
LAST_NAMES: tuple[str, ...] = (
    "Nguyen",
    "Tran",
    "Le",
    "Pham",
    "Hoang",
    "Vu",
    "Dang",
    "Bui",
    "Do",
    "Ngo",
    "Santoso",
    "Wijaya",
    "Halim",
    "Saetang",
    "Srisuk",
    "Chaiyaporn",
    "Reyes",
    "Cruz",
    "Bautista",
    "Garcia",
    "Tan",
    "Lim",
    "Wong",
    "Lee",
    "Abdullah",
    "Rahman",
    "Ismail",
    "Kumar",
    "Ong",
)
EMAIL_DOMAINS: tuple[str, ...] = ("example.com", "example.net", "example.org")

TIERS: tuple[str, ...] = ("standard", "plus", "premium")
TIER_WEIGHTS: tuple[float, ...] = (0.70, 0.22, 0.08)

CHANNELS: tuple[str, ...] = ("web", "ios", "android")
CHANNEL_WEIGHTS: tuple[float, ...] = (0.36, 0.30, 0.34)

PAYMENT_METHODS: tuple[str, ...] = ("e_wallet", "credit_card", "cod", "bank_transfer")
PAYMENT_WEIGHTS: tuple[float, ...] = (0.36, 0.29, 0.25, 0.10)

# Lunar New Year (Tet) start dates; demand drops for about a week.
LUNAR_NEW_YEAR: dict[int, date] = {
    2023: date(2023, 1, 22),
    2024: date(2024, 2, 10),
    2025: date(2025, 1, 29),
    2026: date(2026, 2, 17),
}


def black_friday(year: int) -> date:
    """The day after US Thanksgiving (fourth Thursday of November)."""
    first = date(year, 11, 1)
    first_thursday = first + timedelta(days=(3 - first.weekday()) % 7)
    return first_thursday + timedelta(days=21 + 1)


def demand_multiplier(day: date) -> float:
    """Relative order volume for a calendar day (before the long-term growth trend)."""
    weekday_factor = (0.96, 0.95, 0.97, 0.99, 1.04, 1.10, 1.12)[day.weekday()]
    factor = weekday_factor
    # "Double-day" mega sales that are popular in South-East Asia.
    double_days = {(9, 9): 1.8, (10, 10): 1.7, (11, 11): 2.8, (12, 12): 2.3}
    factor *= double_days.get((day.month, day.day), 1.0)
    bf = black_friday(day.year)
    if day == bf:
        factor *= 2.0
    elif day == bf + timedelta(days=3):  # Cyber Monday
        factor *= 1.5
    if day.month == 12 and 15 <= day.day <= 24:
        factor *= 1.25
    tet = LUNAR_NEW_YEAR.get(day.year)
    if tet is not None and tet - timedelta(days=2) <= day <= tet + timedelta(days=5):
        factor *= 0.55
    return factor
