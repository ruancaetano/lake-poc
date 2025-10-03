import random
from datetime import datetime
from faker import Faker
from typing import Dict, Any

class ProductGenerator:
                
    def __init__(self, locale: str = 'pt_BR'):
        self.fake = Faker(locale)
        self.random = random
        
        self.categories = {
            'Electronics': [
                'Smartphones', 'Laptops', 'Tablets', 'Headphones', 
                'Cameras', 'Gaming', 'Accessories'
            ],
            'Fashion': [
                'Men Clothing', 'Women Clothing', 'Shoes', 'Bags', 
                'Watches', 'Jewelry', 'Accessories'
            ],
            'Home & Garden': [
                'Furniture', 'Decor', 'Kitchen', 'Appliances', 
                'Garden', 'Tools', 'Storage'
            ],
            'Sports': [
                'Fitness', 'Outdoor', 'Team Sports', 'Water Sports',
                'Winter Sports', 'Cycling', 'Running'
            ],
            'Books': [
                'Fiction', 'Non-Fiction', 'Technical', 'Children',
                'Comics', 'Educational', 'Biography'
            ]
        }
        
        self.brands = {
            'Electronics': ['Samsung', 'Apple', 'Sony', 'LG', 'Motorola', 'Xiaomi'],
            'Fashion': ['Nike', 'Adidas', 'Zara', 'H&M', 'Lacoste', 'Calvin Klein'],
            'Home & Garden': ['IKEA', 'Tramontina', 'Electrolux', 'Brastemp'],
            'Sports': ['Nike', 'Adidas', 'Puma', 'Under Armour', 'Decathlon'],
            'Books': ['Editora Globo', 'Companhia das Letras', 'Saraiva', 'Abril']
        }

        self.price_ranges = {
            'Electronics': (50, 3000),
            'Fashion': (20, 500),
            'Home & Garden': (15, 1000),
            'Sports': (25, 800),
            'Books': (10, 150)
        }
        
        self._counter = 0
        
    def _generate_price(self, category: str, subcategory: str) -> tuple:
        min_price, max_price = self.price_ranges.get(category, (10, 100))
        
        price = round(self.random.uniform(min_price, max_price), 2)
        
        cost_ratio = self.random.uniform(0.6, 0.8)
        cost = round(price * cost_ratio, 2)
        
        return price, cost
        
    def generate(self, product_id: str = None) -> Dict[str, Any]:
        if product_id is None:
            self._counter += 1
            product_id = f"PROD_{self._counter:06d}"
            
        category = self.random.choice(list(self.categories.keys()))
        subcategory = self.random.choice(self.categories[category])
        
        brand = self.random.choice(self.brands.get(category, ['Generic']))
        
        model = f"{brand} {self.fake.word().title()}"
            
        name = f"{model} - {subcategory}"
        
        price, cost = self._generate_price(category, subcategory)
        
        status = self.random.choices(
            ['active', 'inactive', 'discontinued'],
            weights=[85, 10, 5]
        )[0]
        
        created_date = self.fake.date_time_between(
            start_date='-2y',
            end_date='now'
        )
        
        return {
            'product_id': product_id,
            'name': name,
            'description': self.fake.text(max_nb_chars=200),
            'category': category,
            'subcategory': subcategory,
            'brand': brand,
            'price': price,
            'cost': cost,
            'weight': round(self.random.uniform(0.1, 5.0), 2),
            'dimensions': f"{self.random.randint(5, 50)}x{self.random.randint(5, 50)}x{self.random.randint(1, 20)}cm",
            'color': self.fake.color_name(),
            'created_date': created_date.isoformat(),
            'status': status,
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        }

