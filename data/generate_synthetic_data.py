"""
Synthetic retail data generator for retail-kpi-analytics.

Single source of truth for all data used in the notebook, SQL and README.
Seeded (42), so every run produces identical output:
  dim_date 731 | dim_store 10 | dim_product 42
  fact_transactions 715,536 | fact_labour 7,310 | fact_shrinkage 5,697

Run from the repo root:  python data/generate_synthetic_data.py
Output: data/generated/*.csv
"""
import pandas as pd
import numpy as np
import random
from datetime import date, timedelta
import os

# ── SET SEED for reproducibility ──────────────────────────────
np.random.seed(42)
random.seed(42)

# ── CREATE OUTPUT FOLDER ──────────────────────────────────────
os.makedirs('data/generated', exist_ok=True)

print("Generating synthetic retail data...")

# ════════════════════════════════════════════
# 1. DIM_DATE
# ════════════════════════════════════════════
start_date = date(2024, 1, 1)
end_date   = date(2025, 12, 31)

dates = []
current = start_date
fiscal_week = 1
while current <= end_date:
    is_weekend = current.weekday() >= 5
    # Reset fiscal week at start of each year
    if current.month == 1 and current.day <= 7 and current.weekday() == 6:
        fiscal_week = 1
    elif current.weekday() == 6:
        fiscal_week += 1
    
    dates.append({
        'date_id':        int(current.strftime('%Y%m%d')),
        'full_date':      current.strftime('%Y-%m-%d'),
        'day_of_week':    current.strftime('%A'),
        'day_number':     current.weekday() + 1,
        'week_number':    current.isocalendar()[1],
        'fiscal_week':    fiscal_week,
        'month_number':   current.month,
        'month_name':     current.strftime('%B'),
        'quarter':        (current.month - 1) // 3 + 1,
        'year':           current.year,
        'is_weekend':     is_weekend,
        'is_bank_holiday': current in [
            date(2024,1,1), date(2024,3,29), date(2024,4,1),
            date(2024,5,6), date(2024,5,27), date(2024,8,26),
            date(2024,12,25), date(2024,12,26),
            date(2025,1,1), date(2025,4,18), date(2025,4,21),
            date(2025,5,5), date(2025,5,26), date(2025,8,25),
            date(2025,12,25), date(2025,12,26),
        ]
    })
    current += timedelta(days=1)

dim_date = pd.DataFrame(dates)
dim_date.to_csv('data/generated/dim_date.csv', index=False)
print(f"✅ dim_date: {len(dim_date)} rows")

# ════════════════════════════════════════════
# 2. DIM_STORE
# ════════════════════════════════════════════
stores = [
    (1, 'London Islington',   'London',   'Standard',    4200, 'manager1@retail.com'),
    (2, 'London Hackney',     'London',   'Express',     2100, 'manager2@retail.com'),
    (3, 'Manchester Central', 'North',    'Superstore',  8500, 'manager3@retail.com'),
    (4, 'Manchester Didsbury','North',    'Standard',    3800, 'manager4@retail.com'),
    (5, 'Birmingham City',    'Midlands', 'Superstore',  9200, 'manager5@retail.com'),
    (6, 'Birmingham Moseley', 'Midlands', 'Standard',    3500, 'manager6@retail.com'),
    (7, 'Cardiff Central',    'Wales',    'Standard',    4100, 'manager7@retail.com'),
    (8, 'Swansea',            'Wales',    'Express',     2300, 'manager8@retail.com'),
    (9, 'Bristol Clifton',    'South',    'Standard',    3900, 'manager9@retail.com'),
    (10,'Southampton',        'South',    'Express',     2600, 'manager10@retail.com'),
]
dim_store = pd.DataFrame(stores, columns=[
    'store_id','store_name','region','store_format',
    'store_size_sqft','manager_email'
])
dim_store['open_date'] = '2020-01-01'
dim_store.to_csv('data/generated/dim_store.csv', index=False)
print(f"✅ dim_store: {len(dim_store)} rows")

# ════════════════════════════════════════════
# 3. DIM_PRODUCT
# ════════════════════════════════════════════
categories = {
    'Ambient':  ['Pasta','Rice','Tinned Tomatoes','Cereal','Coffee','Tea','Biscuits','Crisps','Cooking Oil','Soup'],
    'Fresh':    ['Milk','Bread','Cheese','Yoghurt','Butter','Eggs','Salad','Chicken','Beef Mince','Salmon'],
    'Frozen':   ['Chips','Pizza','Ice Cream','Peas','Fish Fingers','Ready Meals','Burgers','Waffles'],
    'BWS':      ['Lager 4pk','Wine Red','Wine White','Spirits Vodka','Cider 4pk','Prosecco','Ale 4pk'],
    'Non-Food': ['Washing Powder','Shampoo','Toilet Roll','Kitchen Roll','Bin Bags','Toothpaste','Batteries'],
}

products = []
product_id = 1
for category, items in categories.items():
    for i, item in enumerate(items):
        cost = round(random.uniform(0.30, 8.50), 2)
        products.append({
            'product_id':   product_id,
            'product_name': item,
            'category':     category,
            'subcategory':  category + '_sub' + str(i % 3 + 1),
            'unit_cost':    cost,
            'is_active':    True
        })
        product_id += 1

dim_product = pd.DataFrame(products)
dim_product.to_csv('data/generated/dim_product.csv', index=False)
print(f"✅ dim_product: {len(dim_product)} rows")

# ════════════════════════════════════════════
# 4. FACT_TRANSACTIONS (715,536 rows)
# ════════════════════════════════════════════
# Price lookup
price_map = {
    'Ambient': (0.80, 4.50), 'Fresh': (0.60, 6.00),
    'Frozen':  (1.20, 5.50), 'BWS':   (3.50, 18.00),
    'Non-Food':(1.00, 7.00)
}

transactions = []
transaction_id = 1

# Trading days only
trading_days = dim_date[
    (dim_date['is_weekend'] == False) & 
    (dim_date['is_bank_holiday'] == False)
]['date_id'].tolist()

# Weekend days too (retail trades weekends)
all_days = dim_date['date_id'].tolist()

for date_id in all_days:
    row = dim_date[dim_date['date_id'] == date_id].iloc[0]
    is_weekend = row['is_weekend']
    month = row['month_number']
    
    # Seasonal multiplier — Christmas uplift, summer dip
    if month == 12: seasonal = 1.4
    elif month in [11, 1]: seasonal = 1.1
    elif month in [6, 7, 8]: seasonal = 0.9
    else: seasonal = 1.0
    
    # Weekend uplift
    day_multiplier = 1.3 if is_weekend else 1.0
    
    for store_id in range(1, 11):
        # Bigger stores get more transactions
        store_size = dim_store[dim_store['store_id'] == store_id]['store_size_sqft'].values[0]
        base_txns = int(store_size / 50)  # ~40-180 transactions per day
        n_transactions = int(base_txns * seasonal * day_multiplier * random.uniform(0.85, 1.15))
        
        for _ in range(n_transactions):
            # Pick random product weighted toward Fresh and Ambient
            product = dim_product.sample(1, weights=[3,3,3,2,2,2,2,1,1,1,
                                                      3,3,2,2,2,2,2,2,2,2,
                                                      2,2,2,2,2,2,2,2,
                                                      1,1,1,1,1,1,1,
                                                      1,1,1,1,1,1,1]).iloc[0]
            
            cat = product['category']
            min_p, max_p = price_map[cat]
            unit_price = round(random.uniform(min_p, max_p), 2)
            quantity = random.choices([1,2,3,4,5], weights=[50,25,12,8,5])[0]
            
            # Peak hours — morning rush and lunch
            hour = random.choices(
                list(range(7, 22)),
                weights=[5,8,12,10,8,15,12,10,8,6,5,5,4,3,2]
            )[0]
            
            transactions.append({
                'transaction_id':  transaction_id,
                'date_id':         date_id,
                'store_id':        store_id,
                'product_id':      int(product['product_id']),
                'quantity':        quantity,
                'unit_price':      unit_price,
                'transaction_hour':hour,
                'is_promotion':    random.random() < 0.12  # 12% on promotion
            })
            transaction_id += 1

fact_transactions = pd.DataFrame(transactions)
fact_transactions.to_csv('data/generated/fact_transactions.csv', index=False)
print(f"✅ fact_transactions: {len(fact_transactions):,} rows")

# ════════════════════════════════════════════
# 5. FACT_LABOUR
# ════════════════════════════════════════════
labour = []
labour_id = 1

for date_id in all_days:
    for store_id in range(1, 11):
        store_size = dim_store[dim_store['store_id'] == store_id]['store_size_sqft'].values[0]
        
        # Base hours proportional to store size
        base_hours = store_size / 500  # 4-18 hours
        row = dim_date[dim_date['date_id'] == date_id].iloc[0]
        
        # Weekend needs more staff
        if row['is_weekend']:
            hours_scheduled = round(base_hours * 1.3, 1)
        else:
            hours_scheduled = round(base_hours, 1)
        
        # Actual hours vary slightly
        hours_worked = round(hours_scheduled * random.uniform(0.90, 1.05), 1)
        hourly_rate  = round(random.uniform(11.44, 14.50), 2)  # UK NMW to £14.50
        
        labour.append({
            'labour_id':         labour_id,
            'date_id':           date_id,
            'store_id':          store_id,
            'hours_scheduled':   hours_scheduled,
            'hours_worked':      hours_worked,
            'hourly_rate':       hourly_rate,
            'total_labour_cost': round(hours_worked * hourly_rate, 2),
            'headcount':         max(1, int(hours_worked / 8))
        })
        labour_id += 1

fact_labour = pd.DataFrame(labour)
fact_labour.to_csv('data/generated/fact_labour.csv', index=False)
print(f"✅ fact_labour: {len(fact_labour):,} rows")

# ════════════════════════════════════════════
# 6. FACT_SHRINKAGE (with deliberate anomalies for Z-score demo)
# ════════════════════════════════════════════
cause_codes   = ['THEFT', 'WASTE', 'DAMAGE', 'ADMIN_ERROR']
detected_by   = ['STOCKTAKE', 'CCTV', 'MANAGER', 'SYSTEM']

shrinkage = []
shrinkage_id = 1

# Get weekly grouping
dim_date['full_date_dt'] = pd.to_datetime(dim_date['full_date'])

for _, week_row in dim_date.groupby(['year','fiscal_week']).first().reset_index().iterrows():
    fiscal_week = week_row['fiscal_week']
    year        = week_row['year']
    date_id     = int(week_row['date_id'])
    
    for store_id in range(1, 11):
        store_size = dim_store[dim_store['store_id'] == store_id]['store_size_sqft'].values[0]
        
        # Normal shrinkage: ~0.8-1.2% of estimated weekly sales
        base_shrinkage = store_size * random.uniform(0.8, 1.5)
        
        # Inject anomalies into specific stores/weeks for demo purposes
        # Store 3 (Manchester) has a theft spike in fiscal week 20
        if store_id == 3 and fiscal_week == 20:
            base_shrinkage *= 4.5  # Major anomaly — Z-score will catch this
        # Store 7 (Cardiff) has a waste spike in December
        if store_id == 7 and year == 2024 and fiscal_week >= 48:
            base_shrinkage *= 2.8
        
        # Generate 3-8 incidents per store per week
        n_incidents = random.randint(3, 8)
        incident_values = np.random.dirichlet(np.ones(n_incidents)) * base_shrinkage
        
        for val in incident_values:
            product = dim_product.sample(1).iloc[0]
            unit_cost = product['unit_cost']
            units = max(1, int(val / max(unit_cost, 0.1)))
            
            shrinkage.append({
                'shrinkage_id':    shrinkage_id,
                'date_id':         date_id,
                'store_id':        store_id,
                'product_id':      int(product['product_id']),
                'shrinkage_value': round(val, 2),
                'shrinkage_units': units,
                'cause_code':      random.choices(cause_codes, weights=[40,30,20,10])[0],
                'detected_by':     random.choices(detected_by, weights=[35,25,25,15])[0],
            })
            shrinkage_id += 1

fact_shrinkage = pd.DataFrame(shrinkage)
fact_shrinkage.to_csv('data/generated/fact_shrinkage.csv', index=False)
print(f"✅ fact_shrinkage: {len(fact_shrinkage):,} rows")

# ════════════════════════════════════════════
# SUMMARY
# ════════════════════════════════════════════
print("\n" + "="*50)
print("DATA GENERATION COMPLETE")
print("="*50)
print(f"dim_date:          {len(dim_date):>8,} rows")
print(f"dim_store:         {len(dim_store):>8,} rows")
print(f"dim_product:       {len(dim_product):>8,} rows")
print(f"fact_transactions: {len(fact_transactions):>8,} rows")
print(f"fact_labour:       {len(fact_labour):>8,} rows")
print(f"fact_shrinkage:    {len(fact_shrinkage):>8,} rows")
print(f"\nFiles saved to: data/generated/")
print("Next step: run python/load_to_database.py to load into SQLite")

