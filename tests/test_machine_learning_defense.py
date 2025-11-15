import pytest
import asyncio
from unittest.mock import Mock
from yarl import URL
from aiohttp.machine_learning_defense import RequestFeatures, AnomalyDetectionModel, AdaptiveProtection

@pytest.mark.asyncio
async def test_request_features_extract():
    """Test extracting features from a request."""
    # Create a mock ClientRequest object
    mock_request = Mock()
    mock_request.method = 'GET'
    mock_request.url = URL('http://example.com')
    mock_request.headers = {'Host': 'example.com', 'User-Agent': 'Mozilla/5.0'}
    mock_request.cookies = {'session_id': '12345'}
    mock_request._body = b''
    mock_request._get_content_length = Mock(return_value=0)
    
    # Create RequestFeatures instance
    request_features = RequestFeatures()
    
    # Test extract_features method
    features = await request_features.extract_features(mock_request)
    
    assert 'method' in features
    assert features['method'] == 'GET'
    assert 'url' in features
    assert features['url'] == 'http://example.com'
    assert 'headers_count' in features
    assert features['headers_count'] == 2
    assert 'payload_length' in features
    assert features['payload_length'] == 0
    assert 'payload_entropy' in features
    assert features['payload_entropy'] == 0.0
    assert 'request_rate' in features
    assert features['request_rate'] == 0

@pytest.mark.asyncio
async def test_anomaly_detection_model():
    """Test anomaly detection model."""
    model = AnomalyDetectionModel()
    
    # Create some normal request features
    normal_features = [
        {'method': 'GET', 'url': 'http://example.com/page1', 'headers_count': 5, 'payload_length': 0, 'payload_entropy': 0.0, 'request_rate': 0},
        {'method': 'GET', 'url': 'http://example.com/page2', 'headers_count': 5, 'payload_length': 0, 'payload_entropy': 0.0, 'request_rate': 0},
        {'method': 'POST', 'url': 'http://example.com/login', 'headers_count': 6, 'payload_length': 20, 'payload_entropy': 0.5, 'request_rate': 0},
    ]
    
    # Train the model
    model.train(normal_features)
    
    # Test with normal request
    normal_req = {'method': 'GET', 'url': 'http://example.com/page3', 'headers_count': 5, 'payload_length': 0, 'payload_entropy': 0.0, 'request_rate': 0}
    is_anomalous, score = model.predict(normal_req)
    assert not is_anomalous
    
    # Test with anomalous request
    anomalous_req = {'method': 'POST', 'url': 'http://example.com/attack', 'headers_count': 20, 'payload_length': 1000, 'payload_entropy': 0.9, 'request_rate': 100}
    is_anomalous, score = model.predict(anomalous_req)
    assert is_anomalous

@pytest.mark.asyncio
async def test_adaptive_protection():
    """Test adaptive protection module."""
    protection = AdaptiveProtection()
    
    # Create a mock ClientRequest object
    mock_request = Mock()
    mock_request.method = 'GET'
    mock_request.url = URL('http://example.com')
    mock_request.headers = {'Host': 'example.com', 'User-Agent': 'Mozilla/5.0'}
    mock_request.cookies = {'session_id': '12345'}
    mock_request._body = b''
    mock_request._get_content_length = Mock(return_value=0)
    
    # Test with normal request
    is_blocked, action, score = await protection.detect_and_protect(mock_request, '192.168.1.1')
    assert not is_blocked
    assert action == 'allow'
    
    # Test with multiple normal requests
    for i in range(10):
        is_blocked, action, score = await protection.detect_and_protect(mock_request, '192.168.1.2')
        assert not is_blocked
        assert action == 'allow'

if __name__ == '__main__':
    pytest.main([__file__, '-xvs'])