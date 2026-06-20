import requests
import pandas as pd
import numpy as np
import json
import time
from datetime import datetime
from typing import List, Dict, Any

"""
ETL Pipeline combining three data sources:
- API: Users and Posts from JSONPlaceholder
- Generated CSV: Enriched user data
- Generated JSON: Product data with supplier relationships

Performs joins, data cleaning, calculations, and outputs master datasets
"""

def fetch_api_data(url: str) -> List[Dict]:
    """Fetch data from REST API endpoint with error handling"""
    try:
        start_time = time.time()
        response = requests.get(url)
        response.raise_for_status()
        data = response.json()
        elapsed = time.time() - start_time
        print(f"API fetch completed in {elapsed:.2f}s: {len(data)} records from {url}")
        return data
    except Exception as e:
        print(f"API error: {str(e)}")
        return []

def generate_users_enriched_csv(file_path: str) -> None:
    """Generate synthetic enriched user data with 10 records"""
    np.random.seed(42)
    data = {
        'user_id': range(1, 11),
        'department': ['HR', 'IT', 'Sales', 'Marketing', 'Finance', 'IT', 'Sales', 'HR', 'Marketing', 'Finance'],
        'country': ['USA', 'UK', 'Germany', 'France', 'Canada', 'Australia', 'USA', 'UK', 'Germany', 'France'],
        'annual_revenue_usd': np.random.uniform(50000, 200000, size=10).round(2),
        'contract_type': ['Full-time', 'Contractor', 'Part-time', 'Full-time', 'Contractor', 'Full-time', 'Part-time', 'Full-time', 'Contractor', 'Part-time'],
        'active': [True, False, True, True, False, True, True, False, True, True]
    }
    df = pd.DataFrame(data)
    df.to_csv(file_path, index=False)

def generate_products_json(file_path: str) -> None:
    """Generate synthetic product data with 50 records"""
    np.random.seed(42)
    categories = ['Electronics', 'Clothing', 'Home', 'Books', 'Toys']
    data = []
    for i in range(1, 51):
        data.append({
            'product_id': i,
            'name': f'Product {i}',
            'category': np.random.choice(categories),
            'price_usd': round(np.random.uniform(10, 500), 2),
            'stock_qty': np.random.randint(1, 100),
            'supplier_id': np.random.randint(1, 11)
        })
    with open(file_path, 'w') as f:
        json.dump(data, f, indent=2)

def clean_data(df: pd.DataFrame) -> pd.DataFrame:
    """Clean and standardize data types across all columns"""
    # Strip whitespace from string columns
    for col in df.select_dtypes(include='object').columns:
        df[col] = df[col].astype(str).str.strip()
    
    # Convert boolean-like strings to actual booleans
    bool_cols = df.apply(lambda x: x.astype(str).str.lower().isin(['true', 'false', '1', '0']).any())
    for col in bool_cols[bool_cols].index:
        df[col] = df[col].astype(str).str.lower().map({'true': True, 'false': False, '1': True, '0': False})
    
    # Convert numeric columns
    for col in df.columns:
        if df[col].dtype == 'object':
            try:
                df[col] = pd.to_numeric(df[col], errors='coerce')
            except:
                pass
    
    # Convert datetime columns
    for col in df.columns:
        if 'date' in col.lower() or 'created' in col.lower() or 'updated' in col.lower():
            df[col] = pd.to_datetime(df[col], errors='coerce')
    
    return df

def main():
    print("── STARTING ETL PIPELINE ──")
    start_time = time.time()
    metrics = []

    # Generate sample data files
    csv_path = 'users_enriched.csv'
    json_products_path = 'products.json'
    generate_users_enriched_csv(csv_path)
    generate_products_json(json_products_path)
    metrics.append(('Sample Data Generation', 0, 20, time.time() - start_time))
    stage_start = time.time()

    # EXTRACT PHASE
    print("\n── EXTRACT PHASE ──")
    # Fetch API data
    users = fetch_api_data('https://jsonplaceholder.typicode.com/users')
    posts = fetch_api_data('https://jsonplaceholder.typicode.com/posts')
    
    # Convert to DataFrames and prepare for joins
    users_df = pd.json_normalize(users)
    users_df.rename(columns={'id': 'user_id'}, inplace=True)
    posts_df = pd.DataFrame(posts)
    posts_df.rename(columns={'userId': 'user_id', 'id': 'post_id'}, inplace=True)
    
    extract_time = time.time() - stage_start
    metrics.append(('API Data Extraction', 0, len(users) + len(posts), extract_time))
    stage_start = time.time()

    # Read local files
    enriched_users_df = pd.read_csv(csv_path)
    with open(json_products_path, 'r') as f:
        products_data = json.load(f)
    products_df = pd.DataFrame(products_data)
    
    read_time = time.time() - stage_start
    metrics.append(('Local File Reading', 0, len(enriched_users_df) + len(products_df), read_time))
    stage_start = time.time()

    # TRANSFORM PHASE
    print("\n── TRANSFORM PHASE ──")
    # Join users with enriched data
    enriched_users = pd.merge(users_df, enriched_users_df, on='user_id', how='inner')
    enriched_users = clean_data(enriched_users)
    
    # Join posts with enriched users
    enriched_posts = pd.merge(posts_df, enriched_users, on='user_id', how='inner')
    enriched_posts = clean_data(enriched_posts)
    
    # Join products with enriched users
    enriched_products = pd.merge(products_df, enriched_users, left_on='supplier_id', right_on='user_id', how='inner')
    enriched_products = clean_data(enriched_products)
    
    # Calculate derived metrics
    post_counts = enriched_posts.groupby('user_id').size().reset_index(name='post_count')
    enriched_users = pd.merge(enriched_users, post_counts, on='user_id', how='left')
    enriched_users['revenue_per_post'] = (enriched_users['annual_revenue_usd'] / enriched_users['post_count']).round(2)
    
    enriched_products['stock_value'] = (enriched_products['price_usd'] * enriched_products['stock_qty']).round(2)
    
    median_revenue = enriched_users['annual_revenue_usd'].median()
    enriched_users['high_value_supplier'] = enriched_users['annual_revenue_usd'] > median_revenue
    
    transform_time = time.time() - stage_start
    metrics.append(('Data Transformation', 0, len(enriched_users) + len(enriched_posts) + len(enriched_products), transform_time))
    stage_start = time.time()

    # LOAD PHASE
    print("\n── LOAD PHASE ──")
    # Save master datasets
    enriched_posts.to_csv('master_posts.csv', index=False)
    enriched_products.to_csv('master_products.csv', index=False)
    
    # Create Excel summary
    with pd.ExcelWriter('pipeline_summary.xlsx', engine='openpyxl') as writer:
        # Overview sheet
        overview_data = {
            'Metric': ['Total Users', 'Total Posts', 'Total Products', 'Total Suppliers', 'Median Revenue'],
            'Value': [
                len(enriched_users),
                len(enriched_posts),
                len(enriched_products),
                enriched_products['supplier_id'].nunique(),
                round(median_revenue, 2)
            ]
        }
        pd.DataFrame(overview_data).to_excel(writer, sheet_name='Overview', index=False)
        
        # Users sheet
        user_stats = {
            'Active Users': [enriched_users['active'].sum()],
            'Average Revenue': [enriched_users['annual_revenue_usd'].mean().round(2)],
            'High Value Suppliers': [enriched_users['high_value_supplier'].sum()]
        }
        pd.DataFrame(user_stats).to_excel(writer, sheet_name='Users', index=False)
        
        # Posts sheet
        post_stats = {
            'Average Revenue per Post': [enriched_users['revenue_per_post'].mean().round(2)],
            'Total Posts': [len(enriched_posts)],
            'Posts with Content': [enriched_posts['body'].str.len().gt(0).sum()]
        }
        pd.DataFrame(post_stats).to_excel(writer, sheet_name='Posts', index=False)
        
        # Products sheet
        product_stats = {
            'Total Stock Value': [enriched_products['stock_value'].sum().round(2)],
            'Average Price': [enriched_products['price_usd'].mean().round(2)],
            'Low Stock Items (<=10)': [enriched_products[enriched_products['stock_qty'] <= 10].shape[0]]
        }
        pd.DataFrame(product_stats).to_excel(writer, sheet_name='Products', index=False)
    
    load_time = time.time() - stage_start
    metrics.append(('Data Loading', 0, len(enriched_posts) + len(enriched_products), load_time))

    # Print summary
    print("\n── SUMMARY ──")
    print(f"{'Stage':<25} | {'Records In':<10} | {'Records Out':<10} | {'Time (s)':<8}")
    print("-" * 70)
    total_time = 0
    for stage, in_count, out_count, duration in metrics:
        print(f"{stage:<25} | {in_count:<10} | {out_count:<10} | {duration:.2f}")
        total_time += duration
    print(f"\nTotal Pipeline Time: {total_time:.2f} seconds")

if __name__ == '__main__':
    main()