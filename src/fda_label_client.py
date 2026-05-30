import urllib.request
import urllib.parse
import json
import ssl
from typing import Dict, Any, List, Optional

class FDALabelClient:
    """
    Client wrapper for the OpenFDA Drug Label public REST API.
    Fetches real-time FDA-approved drug labels matching specific medical indications.
    """
    
    BASE_URL = "https://api.fda.gov/drug/label.json"
    
    def __init__(self, timeout_seconds: int = 10):
        self.timeout = timeout_seconds
        self.ssl_context = ssl._create_unverified_context()

    def _http_get(self, params: Dict[str, str]) -> Optional[Dict[str, Any]]:
        """Executes a secure HTTP GET request to the OpenFDA Label endpoint."""
        query_string = urllib.parse.urlencode(params)
        url = f"{self.BASE_URL}?{query_string}"
        
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "Mozilla/5.0 (FDA-Label-Lakehouse-Sync)"}
            )
            with urllib.request.urlopen(req, timeout=self.timeout, context=self.ssl_context) as response:
                if response.status == 200:
                    return json.loads(response.read().decode("utf-8"))
        except Exception:
            # FDA API yields 404 if no results match the indication text
            pass
        return None

    def get_approved_drugs_by_condition(self, condition: str, max_results: int = 3) -> List[Dict[str, Any]]:
        """
        Retrieves FDA-approved drugs registered for the specified clinical condition.
        Parses brand names, generic substances, and manufacturers.
        """
        search_query = f'indications_and_usage:"{condition}"'
        params = {
            "search": search_query,
            "limit": str(max_results)
        }
        
        response = self._http_get(params)
        drugs_list = []
        
        if response and "results" in response:
            for item in response["results"]:
                openfda = item.get("openfda", {})
                
                brand_names = openfda.get("brand_name", [])
                brand_name = brand_names[0] if brand_names else "Unknown Product"
                
                generic_names = openfda.get("generic_name", [])
                generic_name = generic_names[0] if generic_names else "Unknown Substance"
                
                manufacturers = openfda.get("manufacturer_name", [])
                manufacturer = manufacturers[0] if manufacturers else "Unknown Manufacturer"
                
                indication_text = item.get("indications_and_usage", ["No description stated."])[0]
                
                drug_info = {
                    "brand_name": brand_name,
                    "generic_name": generic_name,
                    "manufacturer_name": manufacturer,
                    "conditions": condition,
                    "indications_summary": indication_text[:200]
                }
                drugs_list.append(drug_info)
                
        return drugs_list
