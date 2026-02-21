#!/usr/bin/env python3
"""List available Gemini models"""

from google import genai

client = genai.Client(api_key="AIzaSyDDRHE68zh8sho-xgWKIa448N1Wo356oNU")

print("Available Gemini models:")
print("-" * 60)

try:
    for model in client.models.list():
        print(f"  - {model.name}")
        if hasattr(model, 'supported_generation_methods'):
            print(f"    Methods: {model.supported_generation_methods}")
except Exception as e:
    print(f"Error: {e}")
    print("\nTrying alternative model names...")
    
    # Try common model names
    test_models = [
        "gemini-2.0-flash-exp",
        "gemini-1.5-pro",
        "gemini-pro"
    ]
    
    for model_name in test_models:
        try:
            response = client.models.generate_content(
                model=model_name,
                contents="Hello"
            )
            print(f"  ✓ {model_name} - WORKS")
        except Exception as e:
            print(f"  ✗ {model_name} - {str(e)[:60]}")
