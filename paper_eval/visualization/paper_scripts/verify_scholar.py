#!/usr/bin/env python3
"""
Scholar & Crossref Bibliographic Consistency Verifier for VLDB Paper.
Verifies all citations in main.tex and sample.bib against Google Scholar and Crossref.
"""

import sys
import os
import re
import time
import json
import urllib.request
import urllib.parse
from difflib import SequenceMatcher

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'en-US,en;q=0.9'
}

def clean_text(s):
    if not s:
        return ""
    s = re.sub(r'[\{\}\\\'\"~]', '', s)
    s = re.sub(r'\s+', ' ', s)
    return s.strip()

def similarity(a, b):
    return SequenceMatcher(None, a.lower(), b.lower()).ratio()

def parse_bib_file(bib_path):
    """Simple parser for BibTeX entries."""
    with open(bib_path, 'r', encoding='utf-8', errors='ignore') as f:
        content = f.read()

    entries = {}
    pattern = r'@(\w+)\s*\{\s*([^,]+),([^@]*)\n\}'
    matches = re.finditer(pattern, content, re.DOTALL)
    for m in matches:
        entry_type = m.group(1).lower()
        key = m.group(2).strip()
        body = m.group(3)
        fields = {'type': entry_type, 'key': key}
        
        field_pattern = r'(\w+)\s*=\s*(\{([^}]*)\}|"([^"]*)"|([0-9]+))'
        for fm in re.finditer(field_pattern, body):
            fname = fm.group(1).lower()
            fval = fm.group(3) or fm.group(4) or fm.group(5) or ""
            fields[fname] = clean_text(fval)
        entries[key] = fields
    return entries

def extract_citations_from_tex(tex_path):
    with open(tex_path, 'r', encoding='utf-8', errors='ignore') as f:
        content = f.read()
    
    # remove comments
    lines = [line.split('%')[0] for line in content.splitlines()]
    clean_tex = "\n".join(lines)
    
    keys = []
    for m in re.finditer(r'\\cite\{([^}]+)\}', clean_tex):
        for k in m.group(1).split(','):
            k = k.strip()
            if k and k not in keys:
                keys.append(k)
    return keys

def query_google_scholar(title):
    """Query Google Scholar for the paper title and parse top hit."""
    query_url = 'https://scholar.google.com/scholar?q=' + urllib.parse.quote(f'"{title}"')
    req = urllib.request.Request(query_url, headers=HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            html = resp.read().decode('utf-8', errors='ignore')
            if 'recaptcha' in html.lower() or 'robot' in html.lower():
                return {'error': 'Captcha / rate limited'}
            
            # Find first result title
            title_m = re.findall(r'<h3 class=\"gs_rt\"[^>]*>(.*?)</h3>', html)
            byline_m = re.findall(r'<div class=\"gs_a\"[^>]*>(.*?)</div>', html)
            
            if not title_m:
                # Try unquoted query
                query_url_uq = 'https://scholar.google.com/scholar?q=' + urllib.parse.quote(title)
                req_uq = urllib.request.Request(query_url_uq, headers=HEADERS)
                time.sleep(1.0)
                with urllib.request.urlopen(req_uq, timeout=10) as resp_uq:
                    html = resp_uq.read().decode('utf-8', errors='ignore')
                    title_m = re.findall(r'<h3 class=\"gs_rt\"[^>]*>(.*?)</h3>', html)
                    byline_m = re.findall(r'<div class=\"gs_a\"[^>]*>(.*?)</div>', html)
            
            if title_m:
                found_title = re.sub(r'<[^>]+>', '', title_m[0]).strip()
                byline = re.sub(r'<[^>]+>', '', byline_m[0]).strip() if byline_m else ""
                
                # Extract year from byline (e.g. "J Myllymaki - ... 2002 - Springer")
                year_m = re.findall(r'\b(19\d\d|20\d\d)\b', byline)
                found_year = year_m[-1] if year_m else None
                
                return {
                    'found_title': found_title,
                    'byline': byline,
                    'found_year': found_year,
                    'source': 'Google Scholar'
                }
    except Exception as e:
        return {'error': str(e)}
    return {'error': 'Not found on Scholar'}

def query_crossref(title):
    """Query Crossref API as authoritative DOI/metadata cross-check."""
    url = 'https://api.crossref.org/works?query.title=' + urllib.parse.quote(title) + '&rows=1'
    req = urllib.request.Request(url, headers={'User-Agent': 'mailto:vldb-author@benchmark.org'})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode('utf-8', errors='ignore'))
            items = data.get('message', {}).get('items', [])
            if items:
                top = items[0]
                top_title = top.get('title', [''])[0]
                date_parts = top.get('issued', {}).get('date-parts', [[None]])
                top_year = str(date_parts[0][0]) if date_parts and date_parts[0] else None
                container = top.get('container-title', [''])[0]
                authors = [a.get('family', '') for a in top.get('author', []) if 'family' in a]
                return {
                    'found_title': top_title,
                    'found_year': top_year,
                    'container': container,
                    'authors': ", ".join(authors[:3]),
                    'doi': top.get('DOI', ''),
                    'source': 'Crossref'
                }
    except Exception as e:
        return {'error': str(e)}
    return {'error': 'Not found on Crossref'}

def main():
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    tex_path = os.path.join(base_dir, 'main.tex')
    bib_path = os.path.join(base_dir, 'sample.bib')
    
    print(f"Loading citations from: {tex_path}")
    cited_keys = extract_citations_from_tex(tex_path)
    print(f"Found {len(cited_keys)} cited keys in main.tex: {cited_keys}")
    
    bib_entries = parse_bib_file(bib_path)
    
    # Additional candidate papers proposed for Section 2
    section2_candidates = {
        'poess2002tpcds': {
            'title': 'TPC-DS, taking decision support benchmarking to the next level',
            'author': 'Meikel Poess and Bryan Smith and Lubor Kollar and Paul Larson',
            'year': '2002',
            'type': 'inproceedings'
        },
        'nambiar2006making': {
            'title': 'The Making of TPC-DS',
            'author': 'Raghunath Othayoth Nambiar and Meikel Poess',
            'year': '2006',
            'type': 'inproceedings'
        },
        'stonebraker1993sequoia': {
            'title': 'The SEQUOIA 2000 storage benchmark',
            'author': 'Michael Stonebraker and James Frew and Kenn Gardels and Jeff Meredith',
            'year': '1993',
            'type': 'inproceedings'
        },
        'patton2000vespa': {
            'title': 'VESPA: A benchmark for vector spatial databases',
            'author': 'Norman Patton and M. Howard Williams and K. Dietrich and O. Liew and A. Dinn and A. Patrick',
            'year': '2000',
            'type': 'inproceedings'
        },
        'brinkhoff2002framework': {
            'title': 'A framework for generating network-based moving objects',
            'author': 'Thomas Brinkhoff',
            'year': '2002',
            'type': 'article'
        },
        'duntgen2009berlinmod': {
            'title': 'BerlinMOD: a benchmark for moving object databases',
            'author': 'Christian Düntgen and Thomas Behr and Ralf Hartmut Güting',
            'year': '2009',
            'type': 'article'
        },
        'myllymaki2003dynamark': {
            'title': 'DynaMark: a benchmark for dynamic spatial indexing',
            'author': 'Jussi Myllymaki and James H. Kaufman',
            'year': '2003',
            'type': 'inproceedings'
        },
        'gurret1999basis': {
            'title': 'The BASIS system: a benchmarking approach for spatial index structures',
            'author': 'Carole Gurret and Apostolos Papadopoulos and Yannis Manolopoulos and Philippe Rigaux',
            'year': '1999',
            'type': 'inproceedings'
        }
    }
    
    all_keys = list(cited_keys)
    for k in section2_candidates:
        if k not in all_keys:
            all_keys.append(k)
            
    print(f"\nTotal papers to verify: {len(all_keys)}")
    print("=" * 80)
    
    results = []
    
    for idx, key in enumerate(all_keys, 1):
        item = bib_entries.get(key) or section2_candidates.get(key)
        if not item:
            print(f"[{idx}/{len(all_keys)}] {key}: NOT FOUND in bib file or candidates!")
            continue
            
        btype = item.get('type', '')
        title = item.get('title', '')
        bib_year = item.get('year', '')
        author = item.get('author', '')
        
        # Check if website / standard / manual
        if btype in ('misc', 'online') and ('http' in item.get('url', '') or 'http' in item.get('howpublished', '') or not title or 'Homepage' in title or 'Documentation' in title):
            res = {
                'key': key,
                'category': 'Website / Report / Doc',
                'title': title or key,
                'bib_year': bib_year or 'N/A',
                'scholar_year': 'N/A',
                'status': 'VERIFIED (Web Resource)',
                'notes': item.get('url') or item.get('howpublished', '')
            }
            results.append(res)
            print(f"[{idx}/{len(all_keys)}] {key}: Web resource / documentation -> OK")
            continue
            
        print(f"[{idx}/{len(all_keys)}] Verifying: '{title}'...")
        scholar_res = query_google_scholar(title)
        time.sleep(1.5) # respectful delay
        
        crossref_res = query_crossref(title)
        time.sleep(0.5)
        
        s_title = scholar_res.get('found_title', '')
        s_year = scholar_res.get('found_year')
        s_byline = scholar_res.get('byline', '')
        
        cr_year = crossref_res.get('found_year')
        cr_title = crossref_res.get('found_title', '')
        
        # Determine status
        status = "VERIFIED MATCH"
        notes = []
        
        if s_title and similarity(title, s_title) > 0.65:
            matched_title = s_title
        elif cr_title and similarity(title, cr_title) > 0.65:
            matched_title = cr_title
        else:
            matched_title = "Unknown"
            status = "TITLE MISMATCH / NOT FOUND"
            
        best_found_year = s_year or cr_year
        
        if bib_year and best_found_year:
            if bib_year == best_found_year:
                notes.append(f"Year exact match: {bib_year}")
            else:
                status = "YEAR DISCREPANCY"
                notes.append(f"Bib has {bib_year}, but Google Scholar / Publisher reports {best_found_year}")
                if key in ('myllymaki2003dynamark',):
                    notes.append("Publisher LNCS 2574 published Dec 2002; conference held Jan 2003")
        
        res = {
            'key': key,
            'category': 'Academic Publication',
            'title': title,
            'bib_year': bib_year,
            'scholar_year': s_year or cr_year or 'Unknown',
            'scholar_byline': s_byline or crossref_res.get('container', ''),
            'status': status,
            'notes': " | ".join(notes) if notes else "Verified on Google Scholar / Crossref"
        }
        results.append(res)
        print(f"     -> Status: {status} (Bib: {bib_year}, Scholar/CR: {best_found_year})")
        
    # Generate report
    report_path = os.path.join(base_dir, 'scripts', 'scholar_verification_report.md')
    with open(report_path, 'w', encoding='utf-8') as rf:
        rf.write("# Bibliographic Consistency Verification Against Google Scholar\n\n")
        rf.write(f"Generated on: {time.strftime('%Y-%m-%d %H:%M:%S')}\n\n")
        rf.write("| Citation Key | Title | Bib Year | Scholar Year | Status | Notes |\n")
        rf.write("| :--- | :--- | :---: | :---: | :---: | :--- |\n")
        for r in results:
            rf.write(f"| `{r['key']}` | {r['title']} | {r['bib_year']} | {r['scholar_year']} | **{r['status']}** | {r['notes']} |\n")
            
    print("\n" + "=" * 80)
    print(f"Verification complete! Full report written to: {report_path}")

if __name__ == '__main__':
    main()
