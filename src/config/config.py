"""Configuration loader for different environments"""

import os
import yaml
from pathlib import Path
from typing import Any, Optional


class Config:
    """Load and manage configuration for different environments"""
    
    def __init__(self, environment: str = "dev"):
        self.environment = environment
        self.config_dir = Path(__file__).parent
        self.config_file = self.config_dir / f"{environment}.yaml"
        self.config = self._load_config()
    
    def _load_config(self) -> dict:
        """Load configuration from YAML file"""
        if not self.config_file.exists():
            raise FileNotFoundError(f"Config file not found: {self.config_file}")
        
        with open(self.config_file, 'r') as f:
            return yaml.safe_load(f) or {}
    
    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value by key"""
        return self.config.get(key, default)
    
    def get_nested(self, path: str, default: Any = None) -> Any:
        """Get nested configuration value using dot notation"""
        keys = path.split('.')
        value = self.config
        
        for key in keys:
            if isinstance(value, dict):
                value = value.get(key)
            else:
                return default
        
        return value if value is not None else default


def get_config(environment: Optional[str] = None) -> Config:
    """Get configuration instance for the specified environment"""
    if environment is None:
        environment = os.getenv('ENV', 'dev')
    return Config(environment)
