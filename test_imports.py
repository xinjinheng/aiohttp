import sys
import os
sys.path.insert(0, os.path.abspath('.'))

print("Testing machine_learning_defense import...")
try:
    from aiohttp import machine_learning_defense
    print("✓ machine_learning_defense imported successfully")
except Exception as e:
    print(f"✗ machine_learning_defense import failed: {e}")

print("\nTesting circuit_breaker import...")
try:
    from aiohttp import circuit_breaker
    print("✓ circuit_breaker imported successfully")
except Exception as e:
    print(f"✗ circuit_breaker import failed: {e}")

print("\nTesting distributed_session import...")
try:
    from aiohttp import distributed_session
    print("✓ distributed_session imported successfully")
except Exception as e:
    print(f"✗ distributed_session import failed: {e}")

print("\nTesting http3_resource_scheduler import...")
try:
    from aiohttp import http3_resource_scheduler
    print("✓ http3_resource_scheduler imported successfully")
except Exception as e:
    print(f"✗ http3_resource_scheduler import failed: {e}")

print("\nTesting connector import...")
try:
    from aiohttp import connector
    print("✓ connector imported successfully")
except Exception as e:
    print(f"✗ connector import failed: {e}")