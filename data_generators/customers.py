import random
from datetime import datetime, timedelta
from faker import Faker
from typing import Dict, Any

class CustomerGenerator:
    
    def __init__(self, locale: str = 'pt_BR'):
        self.fake = Faker(locale)
        self.random = random
        
        self.states = [
            'SP', 'RJ', 'MG', 'RS', 'PR', 'SC', 'BA', 'GO', 'PE', 'CE',
            'PA', 'DF', 'PB', 'ES', 'MA', 'PI', 'AL', 'RN', 'MT', 'MS',
            'SE', 'RO', 'AC', 'AM', 'RR', 'AP', 'TO'
        ]
        
        self.customer_segments = [
            'Bronze', 'Silver', 'Gold', 'Platinum', 'VIP'
        ]
        
        self.segment_weights = [40, 30, 20, 8, 2]
        
        self._counter = 0
        
    def generate(self, customer_id: str = None) -> Dict[str, Any]:
        if customer_id is None:
            self._counter += 1
            customer_id = f"CUST_{self._counter:06d}"
            
        gender = self.random.choice(['M', 'F'])
        if gender == 'M':
            first_name = self.fake.first_name_male()
        else:
            first_name = self.fake.first_name_female()
            
        last_name = self.fake.last_name()
        
        birth_date = self.fake.date_of_birth(
                minimum_age=18, 
                maximum_age=80
            )
        
        registration_date = self.fake.date_time_between(
            start_date='-5y',
            end_date='now'
        )
        
        state = self.random.choice(self.states)

        
        return {
            'customer_id': customer_id,
            'first_name': first_name,
            'last_name': last_name,
            'email': f"{first_name.lower()}.{last_name.lower()}@{self.fake.free_email_domain()}",
            'phone': self.fake.phone_number(),
            'birth_date': birth_date.isoformat(),
            'gender': gender,
            'registration_date': registration_date.isoformat(),
            'address': {
                'street': self.fake.street_address(),
                'city': self.fake.city(),
                'state': state,
                'zip_code': self.fake.postcode(),
                'country': 'BR'
            },
            'created_at': datetime.now().isoformat(),
            'updated_at': datetime.now().isoformat()
        }

