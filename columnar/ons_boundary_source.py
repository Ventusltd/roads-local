"""Fetch the exact ONS December 2024 BFE edition once, separately from OSM.
No lower-resolution fallback, no parallel requests, no bypass of 403/429.
Original response bytes and normalized polygon bytes are retained together.
"""
import argparse
import json
import time
from pathlib import Path
from urllib.parse import urlparse
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone

import requests
import pyogrio
import shapely
from shapely.geometry import mapping, Point
from shapely.ops import transform
import pyproj

from national_topology import load_boundaries, CODES, BOUNDARY_ITEM
from national_node_index import digest, require

PACKAGE="fe6e26c7-b5d0-406c-8c38-bb06a4387a1d"
CATALOGUE="https://www.data.gov.uk/dataset/"+PACKAGE+"/countries-december-2024-boundaries-uk-bfe"
RESOURCE="4ae84066-affc-4f64-8baa-63383c523553"
CKAN="https://ckan.publishing.service.gov.uk/api/3/action/resource_show?id="+RESOURCE
ITEM="https://www.arcgis.com/sharing/rest/content/items/"+BOUNDARY_ITEM+"?f=json"
HUB="https://open-geography-portalx-ons.hub.arcgis.com/api/download/v1/items/"+BOUNDARY_ITEM+"/shapefile?layers=0"
GPKG="https://open-geography-portalx-ons.hub.arcgis.com/api/download/v1/items/"+BOUNDARY_ITEM+"/geoPackage?layers=0"
SERVICE="https://services1.arcgis.com/ESMARspQHYMw9BZ9/arcgis/rest/services/Countries_December_2024_Boundaries_UK_BFE/FeatureServer/0"
MAX_BYTES=500_000_000
TRANSIENT={408,429,500,502,503,504}

class ProviderDenied(RuntimeError): pass
class RetrievalFailed(RuntimeError): pass

def official_url(url):
    p=urlparse(url)
    host=p.hostname or ""
    require(p.scheme=="https" and not p.username and not p.password and
            (host=="arcgis.com" or host.endswith(".arcgis.com") or
             host=="data.gov.uk" or host.endswith(".data.gov.uk") or
             host=="publishing.service.gov.uk" or host.endswith(".publishing.service.gov.uk")),
            "unapproved source URL")
    return url

def cooldown(value,default):
    if not value:return default
    try:seconds=int(value)
    except ValueError:
        try:seconds=max(0,(parsedate_to_datetime(value)-datetime.now(timezone.utc)).total_seconds())
        except (ValueError,TypeError):raise ProviderDenied("unparseable Retry-After")
    if seconds>120:raise ProviderDenied("provider requests longer cooldown; stop this run")
    return max(default,seconds)

def fetch(session,url,target,events,params=None,max_bytes=MAX_BYTES,attempts=2):
    official_url(url)
    tmp=target.with_suffix(target.suffix+".partial")
    for attempt in range(attempts):
        # Serialize provider requests. No aggressive retry or automatic host rotation.
        time.sleep(3 if attempt==0 else 15)
        tmp.unlink(missing_ok=True)
        try:
            with session.get(url,params=params,stream=True,timeout=(20,180)) as r:
                entry={"url":url,"response_host":urlparse(r.url).hostname,"status":r.status_code,"attempt":attempt+1}
                events.append(entry)
                if r.status_code in (401,403):raise ProviderDenied("provider denied access")
                if r.status_code in TRANSIENT:
                    delay=cooldown(r.headers.get("Retry-After"),15)
                    if attempt+1>=attempts:
                        if r.status_code==429 or r.headers.get("Retry-After"):raise ProviderDenied("provider cooldown remains unresolved")
                        raise RetrievalFailed("transient response exhausted: "+str(r.status_code))
                    time.sleep(delay)
                    continue
                if r.status_code!=200:raise RetrievalFailed("HTTP "+str(r.status_code))
                n=0
                with tmp.open("xb") as f:
                    for b in r.iter_content(1024*1024):
                        n+=len(b)
                        require(n<=max_bytes,"response size ceiling")
                        f.write(b)
                require(n>0,"empty response")
                tmp.rename(target)
                entry.update({"bytes":n,"sha256":digest(target)})
                return entry
        except (requests.Timeout,requests.ConnectionError) as exc:
            events.append({"url":url,"attempt":attempt+1,"transport_error":type(exc).__name__})
            if attempt+1>=attempts:raise RetrievalFailed("transport retry budget exhausted") from exc
        finally:tmp.unlink(missing_ok=True)
    raise RetrievalFailed("retry budget exhausted")

def from_shapefile(path):
    # GDAL VSI ZIP reader avoids extracting arbitrary archive paths.
    frame=pyogrio.read_dataframe("zip://"+str(path.resolve()))
    require(frame.crs is not None,"missing source CRS")
    original=str(frame.crs)
    require(len(frame)==4,"unexpected source feature count")
    frame=frame.to_crs("EPSG:4326")
    cols=[c for c in frame.columns if c.upper()=="CTRY24CD"]
    require(len(cols)==1,"missing edition-specific country code")
    features=[{"type":"Feature","properties":{"CTRY24CD":str(row[cols[0]])},"geometry":mapping(row.geometry)}
              for _,row in frame.iterrows()]
    return features,original

def country_query(session,out,events):
    features=[]
    for code in CODES:
        p=out/(code+".geojson")
        fetch(session,SERVICE+"/query",p,events,
              {"where":"CTRY24CD='"+code+"'","outFields":"CTRY24CD","returnGeometry":"true",
               "outSR":"4326","f":"geojson"})
        data=json.loads(p.read_text())
        require(data.get("type")=="FeatureCollection" and len(data["features"])==1 and
                not data.get("exceededTransferLimit"),"incomplete per-country response")
        features+=data["features"]
    return features,"EPSG:4326"

def checks(path):
    geoms=load_boundaries(path)
    # Independently located island controls. BFE includes tidal realm; do not
    # infer land access from polygon membership.
    # Independently published fixed LAND landmarks, not rounded town/island
    # centroids that can fall in tidal water. Preserve the prior rough point
    # as a diagnostic rather than treating it as an authoritative land control.
    controls=[
      ("E92000001",-1.2923,50.7008,"Isle of Wight Newport Town Clerk's Office","https://gb.britishlistedbuildings.co.uk/101276840-town-clerks-office-newport-and-carisbrooke"),
      ("S92000003",-1.1464,60.1545,"Shetland Lerwick Town Hall","https://gb.britishlistedbuildings.co.uk/200405805-lerwick-town-hall-hillhead-street-lerwick-lerwick"),
      ("S92000003",-1.2738,60.1356,"Shetland Scalloway Castle","https://ancientmonuments.uk/126453-scalloway-castle-shetland-central-ward/map"),
      ("S92000003",-6.394,58.2116,"Lewis Lews Castle","https://gb.britishlistedbuildings.co.uk/200352775-lews-castle-stornoway-lewis-stornoway"),
      ("W92000004",-4.3108,53.2554,"Anglesey Llangefni Town Hall","https://britishlistedbuildings.co.uk/300005738-town-hall-llangefni"),
      ("N92000002",-6.197989,55.293563,"Rathlin archaeological evaluation beside St Thomas Church","https://excavations.ie/report/2006/Antrim/0014789/"),
      ("S92000003",-2.9599,58.9814,"Orkney St Magnus Cathedral","https://gb.britishlistedbuildings.co.uk/200381505-st-magnus-cathedral-broad-street-kirkwall-orkney-islands")]
    results=[]
    for code,x,y,name,source in controls:
        p=Point(x,y);matches=[c for c,g in geoms.items() if g.covers(p)]
        require(matches==[code],"landmark control failed "+name+" matches="+str(matches))
        results.append({"country":code,"name":name,"lon":x,"lat":y,"source":source})
    # Historic Environment Scotland official BNG control for Lerwick.
    x,y=pyproj.Transformer.from_crs("EPSG:27700","EPSG:4326",always_xy=True).transform(447488,1141415)
    require(geoms["S92000003"].covers(Point(x,y)),"official HES BNG control failed")
    results.append({"name":"HES LB37256","source":"https://portal.historicenvironment.scot/designation/LB37256","easting":447488,"northing":1141415,"country":"S92000003","lon":x,"lat":y})
    rough=[c for c,g in geoms.items() if g.covers(Point(-1.15,60.15))]
    require(not any(g.covers(Point(-4.55,54.15)) for g in geoms.values()),"Isle of Man must remain outside UK")
    equal_area=pyproj.Transformer.from_crs("EPSG:4326","EPSG:3035",always_xy=True).transform
    pairs=[]
    for i,c in enumerate(CODES):
        for d in CODES[i+1:]:
            a,b=geoms[c],geoms[d]
            intersection=a.intersection(b)
            overlap=transform(equal_area,intersection).area if not intersection.is_empty else 0
            # Record exact evidence; only a substantial overlapping interior is fatal.
            require(overlap<10000,"country interior overlap exceeds 1 hectare")
            shared=a.boundary.intersection(b.boundary)
            pairs.append({"countries":[c,d],"overlap_m2":overlap,
                "shared_boundary_type":shared.geom_type,"shared_boundary_empty":shared.is_empty})
    return {"countries":[{"code":c,"bounds_wgs84":list(g.bounds),
        "polygon_components":len(g.geoms) if g.geom_type=="MultiPolygon" else 1,
        "coordinate_count":int(shapely.get_num_coordinates(g)),"valid":g.is_valid}
        for c,g in sorted(geoms.items())],"island_controls":results,"prior_rough_shetland_point":{"lon":-1.15,"lat":60.15,"matches":rough,"classification":"diagnostic only; original failure preserved"},"pairwise":pairs}

def run(out):
    out.mkdir(exist_ok=False)
    events=[]
    receipt={"status":"BLOCKED","catalogue":CATALOGUE,"arcgis_item":BOUNDARY_ITEM,
             "edition":"December 2024","catalogue_created":"2025-02-16",
             "resolution":"BFE full resolution extent of realm; generally mean low water; offshore islands included",
             "license":"OGL-3.0 (ONS digital boundary terms); dataset catalogue licence field unset",
             "license_url":"https://www.ons.gov.uk/methodology/geography/licences/",
             "attribution":["Source: Office for National Statistics licensed under the Open Government Licence v.3.0",
                            "Contains OS data © Crown copyright and database right 2025"],
             "normalized_crs":"EPSG:4326","events":events}
    try:
        with requests.Session() as session:
            session.headers["User-Agent"]="Ventus GridAtlas engineering boundary verification/1.0"
            # Exact links independently read from the public data.gov.uk catalogue.
            # CKAN metadata API denied access in previous run; never retry it.
            receipt["catalogue_resource"]=RESOURCE
            receipt["advertised_downloads"]=[HUB,GPKG]
            receipt["catalogue_metadata_access"]="public catalogue verified; CKAN API 403 retained in earlier workflow"
            source=out/"source-shapefile.zip"
            try:
                fetch(session,HUB,source,events)
                with source.open("rb") as f: magic=f.read(4)
                if magic[:2]!=b"PK":
                    require(source.stat().st_size<2_000_000,"unexpected non-ZIP response")
                    status=json.loads(source.read_text())
                    require(status.get("status")=="Pending","unexpected download response")
                    source.rename(out/"shapefile-pending.json")
                    raise RetrievalFailed("official Shapefile export pending; no polling")
                features,source_crs=from_shapefile(source)
                receipt["retrieval"]="official shapefile ZIP"
            except RetrievalFailed:
                # The separately advertised GeoPackage export is the same full
                # resolution edition. No retries of a pending export response.
                gpkg=out/"source.gpkg"
                try:
                    fetch(session,GPKG,gpkg,events)
                    with gpkg.open("rb") as f: magic=f.read(16)
                    if magic!=b"SQLite format 3\x00":
                        require(gpkg.stat().st_size<2_000_000,"unexpected non-GPKG response")
                        status=json.loads(gpkg.read_text())
                        require(status.get("status")=="Pending","unexpected GPKG response")
                        gpkg.rename(out/"geopackage-pending.json")
                        raise RetrievalFailed("official GeoPackage export pending")
                    frame=pyogrio.read_dataframe(gpkg)
                    require(frame.crs is not None and len(frame)==4,"GPKG CRS/features")
                    source_crs=str(frame.crs);frame=frame.to_crs("EPSG:4326")
                    cols=[c for c in frame.columns if c.upper()=="CTRY24CD"]
                    require(len(cols)==1,"GPKG country code")
                    features=[{"type":"Feature","properties":{"CTRY24CD":str(row[cols[0]])},"geometry":mapping(row.geometry)}
                              for _,row in frame.iterrows()]
                    receipt["retrieval"]="official GeoPackage"
                except RetrievalFailed:
                    # Use the publisher's separately documented feature service,
                    # one exact full resolution country per request, no host cycling.
                    features,source_crs=country_query(session,out,events)
                    receipt["retrieval"]="same-edition serial country queries"
            normalized=out/"boundary.geojson"
            features.sort(key=lambda f:next(v for k,v in f["properties"].items() if k.upper()=="CTRY24CD"))
            normalized.write_text(json.dumps({"type":"FeatureCollection","features":features},
                                  separators=(",",":"),sort_keys=True,allow_nan=False)+"\n")
            receipt["source_crs"]=source_crs
            receipt["validation"]=checks(normalized)
            receipt["normalized"]={"bytes":normalized.stat().st_size,"sha256":digest(normalized)}
            receipt["status"]="BOUNDARY_SOURCE_VERIFIED"
    except Exception as e:
        receipt["error"]=str(e);raise
    finally:
        (out/"boundary-receipt.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
        print(json.dumps(receipt,sort_keys=True),flush=True)

RECOVERY_ZIP=(146742537,"b77921f88a273bb4b0e8f96ed1ce49c908474038bca4bdc8723df1bd2b7a60d8")
SHAPEFILE_PIN=(45594898,"ec79fcaf4ce5ad51a99612b036f2efeda16f2272f67890729859445a2ac591f8")

def recover(archive,out):
    import zipfile,shutil
    require((archive.stat().st_size,digest(archive))==RECOVERY_ZIP,"failure artifact identity")
    out.mkdir(exist_ok=False)
    receipt={"status":"BLOCKED","source_artifact_id":16150106425,"source_run":48021273554,
      "source_artifact_bytes":RECOVERY_ZIP[0],"source_artifact_sha256":RECOVERY_ZIP[1],
      "catalogue":CATALOGUE,"arcgis_item":BOUNDARY_ITEM,"source_url":HUB,
      "edition":"December 2024","catalogue_created":"2025-02-16",
      "resolution":"BFE full resolution extent of realm; generally mean low water; offshore islands included",
      "license":"OGL-3.0 (ONS digital boundary terms); catalogue licence field unset",
      "license_url":"https://www.ons.gov.uk/methodology/geography/licences/",
      "attribution":["Source: Office for National Statistics licensed under the Open Government Licence v.3.0",
                     "Contains OS data © Crown copyright and database right 2025"],
      "normalized_crs":"EPSG:4326","network_requests":0}
    try:
        with zipfile.ZipFile(archive) as z:
            names=[i for i in z.infolist() if Path(i.filename).name=="source-shapefile.zip" and not i.is_dir()]
            require(len(names)==1 and names[0].file_size==SHAPEFILE_PIN[0],"source member size")
            source=out/"source-shapefile.zip"
            with z.open(names[0]) as a,source.open("xb") as b:shutil.copyfileobj(a,b,1024*1024)
        require((source.stat().st_size,digest(source))==SHAPEFILE_PIN,"source shapefile SHA")
        features,source_crs=from_shapefile(source)
        normalized=out/"boundary.geojson"
        features.sort(key=lambda f:f["properties"]["CTRY24CD"])
        normalized.write_text(json.dumps({"type":"FeatureCollection","features":features},
                              separators=(",",":"),sort_keys=True,allow_nan=False)+"\n")
        receipt["source_crs"]=source_crs
        receipt["source"]={"bytes":SHAPEFILE_PIN[0],"sha256":SHAPEFILE_PIN[1]}
        receipt["normalized"]={"bytes":normalized.stat().st_size,"sha256":digest(normalized)}
        receipt["validation"]=checks(normalized)
        receipt["status"]="BOUNDARY_SOURCE_VERIFIED"
    except Exception as e:
        receipt["error"]=str(e);raise
    finally:
        (out/"boundary-receipt.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
        print(json.dumps(receipt,sort_keys=True),flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("out",type=Path);p.add_argument("--recover",type=Path)
    a=p.parse_args()
    if a.recover:recover(a.recover,a.out)
    else:run(a.out)
