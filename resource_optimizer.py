#!/usr/bin/env python3
"""
DisasterPulse - Emergency Resource Allocation Optimizer
Prescriptive Decision-Support Algorithm:
Allocates emergency rescue teams, fire tenders, ambulances, and evacuation shelters
based on predicted Disaster Severity Index (DSI) and vulnerable population density.
"""

import math
from typing import Dict, List, Any

class EmergencyResourceOptimizer:
    def __init__(self, available_resources: Dict[str, int] = None):
        self.available_resources = available_resources or {
            "fire_engines": 45,
            "ambulances": 70,
            "evacuation_buses": 30,
            "emergency_shelters": 15,
            "heavy_water_tankers": 25
        }

    def optimize_dispatch(self, cluster_hotspots: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Computes optimal resource allocation across identified disaster clusters.
        Formula:
          Weight = (DSI_Score / 100)^1.5 * log10(Population_Density + 10)
        """
        allocations = []
        total_weight = 0.0

        for cluster in cluster_hotspots:
            dsi = cluster.get("dsi_score", 50.0)
            pop = cluster.get("population_density", 500.0)
            weight = math.pow(dsi / 100.0, 1.5) * math.log10(pop + 10.0)
            cluster["priority_weight"] = weight
            total_weight += weight

        remaining_res = dict(self.available_resources)

        for cluster in sorted(cluster_hotspots, key=lambda x: x["priority_weight"], reverse=True):
            ratio = cluster["priority_weight"] / max(total_weight, 0.001)

            fe = min(math.ceil(self.available_resources["fire_engines"] * ratio), remaining_res["fire_engines"])
            amb = min(math.ceil(self.available_resources["ambulances"] * ratio), remaining_res["ambulances"])
            bus = min(math.ceil(self.available_resources["evacuation_buses"] * ratio), remaining_res["evacuation_buses"])
            shelter = min(math.ceil(self.available_resources["emergency_shelters"] * ratio), remaining_res["emergency_shelters"])
            tanker = min(math.ceil(self.available_resources["heavy_water_tankers"] * ratio), remaining_res["heavy_water_tankers"])

            remaining_res["fire_engines"] -= fe
            remaining_res["ambulances"] -= amb
            remaining_res["evacuation_buses"] -= bus
            remaining_res["emergency_shelters"] -= shelter
            remaining_res["heavy_water_tankers"] -= tanker

            allocations.append({
                "cluster_id": cluster.get("cluster_id", 0),
                "latitude": cluster.get("latitude", 0.0),
                "longitude": cluster.get("longitude", 0.0),
                "severity_level": cluster.get("severity_level", "MODERATE"),
                "dsi_score": cluster.get("dsi_score", 50.0),
                "estimated_population_affected": int(cluster.get("population_density", 500) * 25),
                "dispatch": {
                    "fire_engines": fe,
                    "ambulances": amb,
                    "evacuation_buses": bus,
                    "emergency_shelters": shelter,
                    "water_tankers": tanker
                },
                "recommended_action": (
                    "IMMEDIATE MANDATORY EVACUATION & MULTI-AGENCY AIR-DROP" 
                    if cluster.get("dsi_score", 50.0) >= 65.0 
                    else "DEPLOY ACTIVE PERIMETER CONTAINMENT & MEDICAL TRIAGE"
                )
            })

        return {
            "total_clusters_evaluated": len(cluster_hotspots),
            "total_resources_deployed": {
                k: self.available_resources[k] - remaining_res[k] for k in self.available_resources
            },
            "reserve_resources": remaining_res,
            "cluster_allocations": allocations
        }

if __name__ == "__main__":
    # Test sample clusters from our K-Means model output
    sample_clusters = [
        {"cluster_id": 0, "latitude": 35.37, "longitude": 43.27, "dsi_score": 78.4, "population_density": 1250.0, "severity_level": "CRITICAL"},
        {"cluster_id": 1, "latitude": 48.27, "longitude": -110.35, "dsi_score": 62.1, "population_density": 450.0, "severity_level": "MODERATE"},
        {"cluster_id": 2, "latitude": -13.15, "longitude": -57.40, "dsi_score": 85.0, "population_density": 3200.0, "severity_level": "CRITICAL"},
        {"cluster_id": 3, "latitude": 20.85, "longitude": 98.61, "dsi_score": 45.2, "population_density": 800.0, "severity_level": "MODERATE"},
    ]

    optimizer = EmergencyResourceOptimizer()
    plan = optimizer.optimize_dispatch(sample_clusters)
    import json
    print(json.dumps(plan, indent=2))
