# backend/service/migrate_passwords.py

# This script is a one-time migration tool to hash any existing plaintext passwords in the 'users' table.
# Run this script by executing `python migrate_passwords.py` from the backend/service directory.

import sys
import os
from dotenv import load_dotenv

# Load environment variables from the .env file in the backend directory
env_path = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '.env'))
load_dotenv(dotenv_path=env_path)

# Append the parent directory to sys.path to allow importing from the 'shared' module
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from passlib.context import CryptContext
from shared import db

# Initialize bcrypt context identical to auth.py
_pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

def run_migration():
    print("Checking database for plaintext passwords...")
    
    # Initialize the database pool before requesting a connection
    # Using small minconn/maxconn since this is just a single-threaded script
    db.init_pool(minconn=1, maxconn=2)
    
    conn = None
    try:
        conn = db.get_conn()
        with conn.cursor() as cur:
            # Fetch users whose passwords have NOT been hashed yet.
            # bcrypt hashes typically start with '$2b$' or '$2a$'.
            cur.execute("SELECT id, username, password FROM users WHERE password NOT LIKE '$2b$%%' AND password NOT LIKE '$2a$%%'")
            users = cur.fetchall()

            if not users:
                print("✅ No plaintext passwords found. All accounts are secure.")
                return

            print(f"⚠️ Found {len(users)} user(s) with plaintext passwords. Starting the hashing process...")

            for user_id, username, plain_pw in users:
                # Hash the plaintext password
                hashed_pw = _pwd_context.hash(plain_pw)
                
                # Update the database with the hashed password
                cur.execute("UPDATE users SET password = %s WHERE id = %s", (hashed_pw, user_id))
                print(f"  -> User '{username}' successfully hashed.")

            # Commit the transaction
            conn.commit()
            print("✅ Password migration completed successfully!")
            
    except Exception as e:
        if conn:
            conn.rollback()
        print(f"❌ An error occurred during migration: {e}")
    finally:
        if conn:
            db.release_conn(conn)
        
        # Close the pool gracefully after execution
        db.close_pool()

if __name__ == "__main__":
    run_migration()