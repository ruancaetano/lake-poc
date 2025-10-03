import random
from datetime import datetime
from faker import Faker
from typing import Dict, Any, List

class OrderGenerator:    
    def __init__(self, locale: str = 'pt_BR'):
        self.fake = Faker(locale)
        self.random = random
        
        self.payment_methods = [
            'credit_card', 'debit_card', 'pix', 'boleto', 'paypal'
        ]
        
        self.shipping_methods = [
            'standard', 'express', 'same_day', 'pickup'
        ]
        
        self.order_statuses = [
            'pending', 'confirmed', 'processing', 'shipped', 
            'delivered', 'cancelled', 'returned'
        ]
        
        # Contador para IDs únicos
        self._counter = 0
        
    def _generate_items(self, product_ids: List[str]) -> List[Dict[str, Any]]:
        num_items = self.random.choices([1, 2, 3, 4, 5], weights=[50, 30, 15, 4, 1])[0]
        
        items = []
        selected_products = self.random.sample(product_ids, min(num_items, len(product_ids)))
        
        for product_id in selected_products:
            quantity = self.random.choices([1, 2, 3, 4, 5], weights=[70, 20, 7, 2, 1])[0]
            
            base_price = self.random.uniform(10, 500)
            unit_price = round(base_price, 2)
            
            discount_pct = self.random.choices(
                [0, 5, 10, 15, 20, 25, 30],
                weights=[40, 20, 15, 10, 8, 5, 2]
            )[0]
            
            discount = round(unit_price * quantity * discount_pct / 100, 2)
            total = round(unit_price * quantity - discount, 2)
            
            items.append({
                'product_id': product_id,
                'quantity': quantity,
                'unit_price': unit_price,
                'discount': discount,
                'total': total
            })
            
        return items
        
    def generate(self, customer_ids: List[str], product_ids: List[str], 
                 order_id: str = None, timestamp: datetime = None) -> Dict[str, Any]:
        
        if order_id is None:
            self._counter += 1
            order_id = f"ORD_{self._counter:06d}"
            
        if timestamp is None:
            timestamp = datetime.now()
            
        customer_id = self.random.choice(customer_ids)
        
        items = self._generate_items(product_ids)
        
        subtotal = sum(item['total'] for item in items)
        
        shipping_method = self.random.choices(
            self.shipping_methods
        )[0]
        
        shipping_costs = {
            'standard': (5, 15),
            'express': (15, 30),
            'same_day': (25, 50),
            'pickup': (0, 0)
        }
        
        min_shipping, max_shipping = shipping_costs[shipping_method]
        shipping_cost = round(self.random.uniform(min_shipping, max_shipping), 2)
        
        # Desconto adicional no pedido (ocasional)
        order_discount = 0
        if self.random.random() < 0.15:  # 15% chance de desconto
            order_discount = round(subtotal * self.random.uniform(0.05, 0.20), 2)
            
        # Impostos (aproximadamente 10-15%)
        tax_rate = self.random.uniform(0.10, 0.15)
        tax_amount = round((subtotal - order_discount) * tax_rate, 2)
        
        # Total final
        total_amount = subtotal - order_discount + shipping_cost + tax_amount
        
        # Método de pagamento
        payment_method = self.random.choices(
            self.payment_methods,
        )[0]
        
        # Status do pagamento
        payment_status = self.random.choices(
            ['approved', 'pending', 'declined'],
            weights=[85, 10, 5]
        )[0]
        
        # Status do pedido
        if payment_status == 'declined':
            status = 'cancelled'
        else:
            status = self.random.choices(
                self.order_statuses[:5],  
                weights=[5, 10, 15, 35, 35]
            )[0]
            
        shipping_address = {
            'street': self.fake.street_address(),
            'city': self.fake.city(),
            'state': self.random.choice(['SP', 'RJ', 'MG', 'RS', 'PR', 'SC']),
            'zip_code': self.fake.postcode(),
            'country': 'BR'
        }
        
        return {
            'order_id': order_id,
            'customer_id': customer_id,
            'order_date': timestamp.isoformat(),
            'status': status,
            'payment_method': payment_method,
            'payment_status': payment_status,
            'shipping_method': shipping_method,
            'shipping_cost': shipping_cost,
            'discount_amount': order_discount,
            'tax_amount': tax_amount,
            'total_amount': round(total_amount, 2),
            'currency': 'BRL',
            'items': items,
            'shipping_address': shipping_address,
            'created_at': timestamp.isoformat(),
            'updated_at': timestamp.isoformat()
        }

