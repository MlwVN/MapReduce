from services.auth.security import hash_password

# Use the exact function from your own security.py
plain_password = "1234"
correct_hash = hash_password(plain_password)

print(f"Use this EXACT string for your database update:")
print(correct_hash)