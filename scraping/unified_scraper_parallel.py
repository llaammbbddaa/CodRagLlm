#!/usr/bin/env python3
"""
Unified College of the Desert Data Scraper - Parallelized Version

This script combines both program catalog and course data scrapers into a single
unified script with parallel processing for maximum performance.
"""

import requests
from bs4 import BeautifulSoup
import json
import time
import re
from typing import Dict, List, Any, Optional, Tuple
from urllib.parse import urljoin, urlparse
from pathlib import Path
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
from datetime import datetime, timedelta
from collections import defaultdict

# Constants for Program Scraping
PROGRAM_BASE_URL = "https://catalog.collegeofthedesert.edu"
PROGRAMS_URL = f"{PROGRAM_BASE_URL}/programs/"
PROGRAM_DATA_DIR = Path("program_data")
PROGRAMS_FILE = PROGRAM_DATA_DIR / "programs.json"
PROGRAM_METADATA_FILE = PROGRAM_DATA_DIR / "program_metadata.json"
PROGRAM_PROGRESS_FILE = PROGRAM_DATA_DIR / "scraping_progress.json"

# Constants for Course Scraping
COURSE_SEARCH_URL = "https://ss.collegeofthedesert.edu/Student/Courses/PostSearchCriteria"
COURSE_DATA_DIR = Path("course_data")
COURSE_CACHE_FILE = COURSE_DATA_DIR / "all_courses.json"
COURSE_METADATA_FILE = COURSE_DATA_DIR / "metadata.json"

# All available subjects at College of the Desert
ALL_SUBJECTS = [
    "ACC", "ADJ", "AG", "AHS", "AIR", "AM", "ANTH", "AR", "ARA", "ARCH",
    "ART", "ASL", "AST", "AT", "AUT", "BI", "BIO", "BIS", "BIT", "BOT",
    "BUMA", "BUS", "CA", "CD", "CET", "CHEM", "CIS", "CJ", "CLP", "CMS",
    "COA", "COMM", "COS", "CSA", "CUL", "DA", "DGA", "DMA", "DS", "ECE",
    "ECO", "ED", "EGR", "ELM", "EMS", "ENG", "ENGR", "ENT", "ENV", "ESL",
    "FA", "FRE", "FS", "GEG", "GEO", "GER", "GRN", "HE", "HEB", "HI",
    "HIT", "HO", "HS", "HUM", "IT", "ITA", "JOU", "JPN", "KIN", "LDR",
    "LIB", "MA", "MATH", "MET", "MIC", "MKT", "ML", "MST", "MU", "NR",
    "NRS", "NUT", "PH", "PHIL", "PHO", "PHT", "PHYS", "POR", "PS", "PSY",
    "PSYC", "RDG", "REL", "RES", "RNG", "RRT", "RUS", "SOC", "SPAN",
    "SPE", "SUS", "TA", "VN", "VT", "WELD", "WORK", "ZOO"
]

# Thread-safe lock for writing to shared resources
write_lock = threading.Lock()


class UnifiedParallelScraper:
    """Unified scraper for both programs and courses with parallel processing"""

    def __init__(self, max_workers: int = 10):
        self.max_workers = max_workers
        
        # Program scraping data
        self.programs = {}
        self.program_metadata = {
            'last_updated': None,
            'total_programs': 0,
            'total_certificates': 0,
            'total_degrees': 0,
            'scrape_duration': 0
        }
        self.program_progress = {
            'completed': 0,
            'total': 0,
            'current_programs': [],
            'failed_programs': []
        }
        
        # Course scraping data
        self.course_data = defaultdict(dict)
        self.course_metadata = {
            'last_updated': None,
            'subjects_scraped': [],
            'terms_scraped': [],
            'total_courses': 0,
            'total_sections': 0,
            'scrape_duration': 0,
            'parallelization': {
                'max_workers': max_workers,
                'total_requests': 0,
                'successful_requests': 0,
                'failed_requests': 0
            }
        }
        self.course_progress = {
            'completed': 0,
            'total': 0,
            'failed': []
        }

    def create_session(self) -> requests.Session:
        """Create a new session for thread safety"""
        session = requests.Session()
        session.headers.update({
            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
        })
        return session

    # ============================================================================
    # PROGRAM SCRAPING METHODS
    # ============================================================================

    def scrape_programs_list(self) -> List[Dict[str, Any]]:
        """Scrape the main programs page to get list of all programs"""
        print("Fetching programs list from catalog...")
        session = self.create_session()

        try:
            response = session.get(PROGRAMS_URL, timeout=30)
            response.raise_for_status()
            soup = BeautifulSoup(response.content, 'html.parser')

            programs = []

            # Find the programs table
            table = soup.find('table')
            if not table:
                print("Could not find programs table")
                return programs

            # Process each row in the table (skip header)
            rows = table.find_all('tr')[1:]  # Skip header row

            for row in rows:
                cells = row.find_all('td')
                if len(cells) >= 4:
                    # Extract program name and link
                    name_cell = cells[0]
                    link_elem = name_cell.find('a')

                    if link_elem:
                        program_name = link_elem.get_text(strip=True)
                        program_url = urljoin(PROGRAM_BASE_URL, link_elem.get('href', ''))

                        # Extract program types (Certificate, Associate Degree, etc.)
                        cert_types = []
                        if cells[1].get_text(strip=True):  # Certificate column
                            cert_types.append('Certificate')
                        if cells[2].get_text(strip=True):  # Associate Degree column
                            cert_types.append('Associate Degree')
                        if cells[3].get_text(strip=True):  # Transfer Degree column
                            cert_types.append('Transfer Degree')

                        program_info = {
                            'name': program_name,
                            'url': program_url,
                            'types': cert_types
                        }
                        programs.append(program_info)

            print(f"Found {len(programs)} programs")
            return programs

        except Exception as e:
            print(f"Error scraping programs list: {e}")
            return []

    def scrape_single_program(self, program_info: Dict[str, Any], session: requests.Session) -> Tuple[str, Optional[Dict[str, Any]]]:
        """Scrape a single program and all its requirements"""
        program_name = program_info['name']

        try:
            # First scrape the program page
            program_data = self._scrape_program_page(program_info, session)

            if program_data:
                # Then scrape requirements for each specific program
                for specific_program in program_data['specific_programs']:
                    self._scrape_program_requirements(specific_program, session)
                    time.sleep(0.1)  # Small delay between requirements pages

                return program_name, program_data
            else:
                return program_name, None

        except Exception as e:
            print(f"Error processing {program_name}: {e}")
            return program_name, None

    def _scrape_program_page(self, program_info: Dict[str, Any], session: requests.Session) -> Optional[Dict[str, Any]]:
        """Scrape individual program page to get specific degree/certificate options"""
        program_name = program_info['name']
        program_url = program_info['url']

        try:
            response = session.get(program_url, timeout=30)
            response.raise_for_status()
            soup = BeautifulSoup(response.content, 'html.parser')

            program_data = {
                'name': program_name,
                'url': program_url,
                'types': program_info['types'],
                'description': '',
                'specific_programs': []
            }

            # Extract program description
            description_elem = soup.find('div', class_='page-content')
            if description_elem:
                desc_p = description_elem.find('p')
                if desc_p:
                    program_data['description'] = desc_p.get_text(strip=True)

            # Find links to specific program requirements
            links = soup.find_all('a', href=True)

            for link in links:
                href = link.get('href', '')
                link_text = link.get_text(strip=True)

                # Skip empty links or navigation links
                if not link_text or len(link_text) < 5:
                    continue

                # Skip navigation and non-program links
                skip_patterns = [
                    '#', 'javascript:', 'mailto:', 'tel:',
                    'earn-a-certificate', 'transfer-to-four',
                    'catalog-home', 'academic-programs'
                ]

                if any(skip in href.lower() for skip in skip_patterns):
                    continue

                # Only include links that are likely program-specific
                program_name_parts = program_name.lower().replace(' ', '-').replace('&', '').replace(',', '')

                # Look for program-specific links
                is_program_link = (
                    program_name_parts in href.lower() or
                    any(keyword in href.lower() for keyword in ['certificate-of-', 'as-', 'aa-', '-as/', '-aa/']) or
                    any(keyword in link_text.lower() for keyword in ['certificate of', 'associate of', 'degree', 'as-t', 'aa-t'])
                )

                # Additional check: link should be within the same program directory
                base_program_path = urlparse(program_url).path
                link_path = urlparse(urljoin(program_url, href)).path

                if is_program_link and link_path.startswith(base_program_path):
                    full_url = urljoin(program_url, href)

                    # Extract program type from link text or URL
                    program_type = self._determine_program_type(link_text, href)

                    specific_program = {
                        'name': link_text,
                        'url': full_url,
                        'type': program_type,
                        'requirements': {}
                    }

                    program_data['specific_programs'].append(specific_program)

            return program_data

        except Exception as e:
            print(f"    Error scraping program page {program_name}: {e}")
            return None

    def _scrape_program_requirements(self, specific_program: Dict[str, Any], session: requests.Session) -> Dict[str, Any]:
        """Scrape specific program requirements page"""
        program_name = specific_program['name']
        program_url = specific_program['url']

        try:
            response = session.get(program_url, timeout=30)
            response.raise_for_status()
            soup = BeautifulSoup(response.content, 'html.parser')

            requirements = {
                'core_courses': [],
                'elective_courses': [],
                'general_education': [],
                'total_units': 0,
                'program_description': '',
                'career_opportunities': [],
                'learning_outcomes': []
            }

            # Extract program description
            desc_div = soup.find('div', class_='page-content')
            if desc_div:
                desc_p = desc_div.find('p')
                if desc_p:
                    requirements['program_description'] = desc_p.get_text(strip=True)

            # Look for course requirements in various formats
            self._extract_course_requirements(soup, requirements)

            # Extract total units if mentioned
            self._extract_total_units(soup, requirements)

            # Extract career opportunities
            self._extract_career_info(soup, requirements)

            # Extract learning outcomes
            self._extract_learning_outcomes(soup, requirements)

            specific_program['requirements'] = requirements
            return specific_program

        except Exception as e:
            print(f"      Error scraping requirements for {program_name}: {e}")
            return specific_program

    def _determine_program_type(self, link_text: str, href: str) -> str:
        """Determine the type of program from link text or URL"""
        text_lower = link_text.lower()
        href_lower = href.lower()

        if 'certificate' in text_lower or 'certificate' in href_lower:
            if 'achievement' in text_lower:
                return 'Certificate of Achievement'
            elif 'completion' in text_lower:
                return 'Certificate of Completion'
            else:
                return 'Certificate'
        elif 'aa-t' in text_lower or 'aa-t' in href_lower or 'transfer' in text_lower:
            return 'Associate Degree for Transfer (AA-T/AS-T)'
        elif 'as' in href_lower and 'degree' in text_lower:
            return 'Associate of Science (AS)'
        elif 'aa' in href_lower and 'degree' in text_lower:
            return 'Associate of Arts (AA)'
        elif 'employment' in text_lower or 'preparation' in text_lower:
            return 'Employment Preparation'
        else:
            return 'Program'

    def _extract_course_requirements(self, soup: BeautifulSoup, requirements: Dict[str, Any]):
        """Extract course requirements from the page"""
        # Look for course codes in multiple formats (e.g., CIS-010, CIS 010)
        course_pattern = re.compile(r'\b[A-Z]{2,5}[-\s][0-9]{3}[A-Z]?\b')

        # First, try to extract from tables (most structured)
        tables = soup.find_all('table')
        for table in tables:
            self._extract_courses_from_table(table, requirements)

        # Then look for course codes in general text
        page_text = soup.get_text()
        course_codes = set(course_pattern.findall(page_text))

        # Normalize course codes (replace spaces with dashes)
        normalized_codes = set()
        for code in course_codes:
            normalized_code = code.replace(' ', '-')
            normalized_codes.add(normalized_code)

        # Add any additional courses not found in tables
        existing_codes = set()
        for course_list in [requirements['core_courses'], requirements['elective_courses'], requirements['general_education']]:
            existing_codes.update(course['code'] for course in course_list)

        for course_code in normalized_codes:
            if course_code not in existing_codes:
                course_context = self._get_course_context(soup, course_code)
                course_info = {
                    'code': course_code,
                    'title': '',
                    'units': 0,
                    'context': course_context,
                    'category': self._categorize_course(course_context)
                }

                # Add to appropriate category
                if 'core' in course_context.lower() or 'required' in course_context.lower():
                    requirements['core_courses'].append(course_info)
                elif 'elective' in course_context.lower() or 'choose' in course_context.lower():
                    requirements['elective_courses'].append(course_info)
                elif 'general education' in course_context.lower() or 'ge' in course_context.lower():
                    requirements['general_education'].append(course_info)
                else:
                    requirements['core_courses'].append(course_info)

    def _extract_courses_from_table(self, table: BeautifulSoup, requirements: Dict[str, Any]):
        """Extract course information from a table"""
        rows = table.find_all('tr')
        if not rows:
            return

        # Try to identify the header row
        header_row = rows[0]
        headers = [th.get_text(strip=True).lower() for th in header_row.find_all(['th', 'td'])]

        # Find column indices
        code_col = -1
        title_col = -1
        units_col = -1

        for i, header in enumerate(headers):
            if any(keyword in header for keyword in ['code', 'course']):
                code_col = i
            elif any(keyword in header for keyword in ['title', 'name', 'description']):
                title_col = i
            elif any(keyword in header for keyword in ['unit', 'credit', 'hour']):
                units_col = i

        # Process data rows
        current_category = 'core'  # Default category

        for row in rows[1:]:  # Skip header
            cells = row.find_all(['td', 'th'])
            if len(cells) < 2:
                continue

            cell_texts = [cell.get_text(strip=True) for cell in cells]

            # Check if this is a category header row
            if len(cells) == 1 or (len(cells) > 1 and not cell_texts[1]):
                category_text = cell_texts[0].lower()
                if any(keyword in category_text for keyword in ['required', 'core', 'major']):
                    current_category = 'core'
                elif any(keyword in category_text for keyword in ['elective', 'choose', 'select']):
                    current_category = 'elective'
                elif any(keyword in category_text for keyword in ['general education', 'ge', 'breadth']):
                    current_category = 'general_education'
                continue

            # Extract course information
            course_code = ''
            course_title = ''
            course_units = 0

            if code_col >= 0 and code_col < len(cell_texts):
                course_code = cell_texts[code_col].replace(' ', '-')

            if title_col >= 0 and title_col < len(cell_texts):
                course_title = cell_texts[title_col]

            if units_col >= 0 and units_col < len(cell_texts):
                try:
                    units_text = cell_texts[units_col]
                    units_match = re.search(r'(\d+(?:\.\d+)?)', units_text)
                    if units_match:
                        course_units = float(units_match.group(1))
                except:
                    pass

            # Only add if we have a valid course code
            if course_code and re.match(r'^[A-Z]{2,5}-[0-9]{3}[A-Z]?$', course_code):
                course_info = {
                    'code': course_code,
                    'title': course_title,
                    'units': course_units,
                    'context': f'From table: {current_category}',
                    'category': current_category
                }

                # Add to appropriate category
                if current_category == 'core':
                    requirements['core_courses'].append(course_info)
                elif current_category == 'elective':
                    requirements['elective_courses'].append(course_info)
                elif current_category == 'general_education':
                    requirements['general_education'].append(course_info)
                else:
                    requirements['core_courses'].append(course_info)

    def _get_course_context(self, soup: BeautifulSoup, course_code: str) -> str:
        """Get the context around a course code"""
        for elem in soup.find_all(string=re.compile(course_code)):
            parent = elem.parent
            if parent:
                context = parent.get_text(strip=True)
                if len(context) > 20:
                    return context[:200]
        return ""

    def _categorize_course(self, context: str) -> str:
        """Categorize a course based on its context"""
        context_lower = context.lower()

        if any(word in context_lower for word in ['core', 'required', 'must', 'complete']):
            return 'core'
        elif any(word in context_lower for word in ['elective', 'choose', 'select', 'option']):
            return 'elective'
        elif any(word in context_lower for word in ['general education', 'ge', 'breadth']):
            return 'general_education'
        else:
            return 'core'

    def _extract_total_units(self, soup: BeautifulSoup, requirements: Dict[str, Any]):
        """Extract total units/credits for the program"""
        unit_pattern = re.compile(r'(\d+)\s*(?:units?|credits?)', re.IGNORECASE)
        page_text = soup.get_text()

        matches = unit_pattern.findall(page_text)
        if matches:
            units = max(int(match) for match in matches)
            requirements['total_units'] = units

    def _extract_career_info(self, soup: BeautifulSoup, requirements: Dict[str, Any]):
        """Extract career opportunities information"""
        career_keywords = ['career', 'employment', 'job', 'occupation', 'profession']

        for elem in soup.find_all(['h2', 'h3', 'h4', 'strong', 'b']):
            text = elem.get_text().lower()
            if any(keyword in text for keyword in career_keywords):
                next_elem = elem.find_next_sibling()
                if next_elem:
                    career_text = next_elem.get_text(strip=True)
                    if career_text:
                        requirements['career_opportunities'].append(career_text)

    def _extract_learning_outcomes(self, soup: BeautifulSoup, requirements: Dict[str, Any]):
        """Extract learning outcomes"""
        outcome_keywords = ['outcome', 'objective', 'goal', 'competenc', 'skill']

        for elem in soup.find_all(['h2', 'h3', 'h4', 'strong', 'b']):
            text = elem.get_text().lower()
            if any(keyword in text for keyword in outcome_keywords):
                next_elem = elem.find_next_sibling()
                if next_elem:
                    if next_elem.name in ['ul', 'ol']:
                        for li in next_elem.find_all('li'):
                            outcome_text = li.get_text(strip=True)
                            if outcome_text:
                                requirements['learning_outcomes'].append(outcome_text)
                    else:
                        outcome_text = next_elem.get_text(strip=True)
                        if outcome_text:
                            requirements['learning_outcomes'].append(outcome_text)

    def scrape_all_programs(self, limit: Optional[int] = None):
        """Scrape all programs and their requirements using parallel processing"""
        start_time = time.time()

        print("\n" + "="*70)
        print("STARTING PROGRAM SCRAPING")
        print("="*70)
        print(f"Using {self.max_workers} worker threads")

        # Get list of all programs
        programs_list = self.scrape_programs_list()

        if limit:
            programs_list = programs_list[:limit]
            print(f"Limited to first {limit} programs for testing")

        total_programs = len(programs_list)
        self.program_progress['total'] = total_programs

        # Use ThreadPoolExecutor for parallel processing
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            # Submit all tasks
            future_to_program = {}
            for program_info in programs_list:
                # Create a new session for each thread
                session = self.create_session()
                future = executor.submit(self.scrape_single_program, program_info, session)
                future_to_program[future] = program_info

            # Process completed tasks
            for future in as_completed(future_to_program):
                program_info = future_to_program[future]
                try:
                    program_name, program_data = future.result()

                    if program_data:
                        with write_lock:
                            self.programs[program_name] = program_data
                            self.program_progress['completed'] += 1

                        print(f"[{self.program_progress['completed']}/{total_programs}] Completed: {program_name}")
                    else:
                        with write_lock:
                            self.program_progress['failed_programs'].append(program_name)
                            self.program_progress['completed'] += 1

                        print(f"[{self.program_progress['completed']}/{total_programs}] Failed: {program_name}")

                except Exception as e:
                    print(f"Error processing future for {program_info['name']}: {e}")
                    with write_lock:
                        self.program_progress['failed_programs'].append(program_info['name'])
                        self.program_progress['completed'] += 1

        # Update metadata
        self.program_metadata['last_updated'] = datetime.now().isoformat()
        self.program_metadata['total_programs'] = len(self.programs)
        self.program_metadata['scrape_duration'] = time.time() - start_time

        # Count certificates and degrees
        cert_count = 0
        degree_count = 0

        for program_data in self.programs.values():
            for specific_program in program_data['specific_programs']:
                if 'certificate' in specific_program['type'].lower():
                    cert_count += 1
                elif 'degree' in specific_program['type'].lower():
                    degree_count += 1

        self.program_metadata['total_certificates'] = cert_count
        self.program_metadata['total_degrees'] = degree_count

        print(f"\nProgram scrape completed in {self.program_metadata['scrape_duration']:.1f} seconds")
        print(f"Total programs: {self.program_metadata['total_programs']}")
        print(f"Total certificates: {cert_count}")
        print(f"Total degrees: {degree_count}")

        if self.program_progress['failed_programs']:
            print(f"\nFailed to scrape {len(self.program_progress['failed_programs'])} programs:")
            for prog in self.program_progress['failed_programs'][:10]:
                print(f"  - {prog}")
            if len(self.program_progress['failed_programs']) > 10:
                print(f"  ... and {len(self.program_progress['failed_programs']) - 10} more")

    # ============================================================================
    # COURSE SCRAPING METHODS
    # ============================================================================

    def get_available_terms(self, include_past: int = 1) -> List[str]:
        """Generate list of available terms (past, current and future)"""
        terms = []
        now = datetime.now()

        # Include past terms if requested
        for i in range(-include_past, 3):
            future_date = now + timedelta(days=i*120)  # Roughly 4 months apart
            future_year = future_date.year
            future_month = future_date.month

            year_short = str(future_year)[-2:]

            if future_month >= 8:  # Fall
                terms.append(f"{year_short}/FA")
            elif future_month >= 5:  # Summer
                terms.append(f"{year_short}/SU")
            else:  # Spring
                terms.append(f"{year_short}/SP")

        # Remove duplicates and return sorted
        return sorted(list(dict.fromkeys(terms)))

    def _format_term_name(self, term: str) -> str:
        """Format term code to readable name"""
        try:
            year, semester = term.split('/')
            year_full = 2000 + int(year)
            sem_names = {'SP': 'Spring', 'SU': 'Summer', 'FA': 'Fall'}
            return f"{sem_names.get(semester, semester)} {year_full}"
        except:
            return term

    def fetch_single_subject_term(self, subject: str, term: str, session: requests.Session) -> Tuple[str, str, Optional[Dict[str, Any]]]:
        """Fetch courses for a single subject/term combination"""
        payload = {
            "keyword": "",
            "terms": [term],
            "subjects": [subject],
            "pageNumber": 1,
            "quantityPerPage": 500,
            "searchResultsView": "SectionListing",
            "openSections": False,
            "subjectsBadge": [{
                "Value": subject,
                "Description": subject,
                "Count": 0,
                "Selected": True
            }],
            "termFiltersBadge": [{
                "Value": term,
                "Description": self._format_term_name(term),
                "Count": 0,
                "Selected": True
            }]
        }

        try:
            session.headers.update({
                'Content-Type': 'application/json',
                'Accept': 'application/json'
            })
            response = session.post(COURSE_SEARCH_URL, json=payload, timeout=30)
            response.raise_for_status()
            data = response.json()

            # Parse and structure the data from sections
            courses_dict = {}

            # Process each section and group by course
            for section in data.get('Sections', []):
                course_data = section.get('Course', {})
                course_id = course_data.get('Id', '')

                # If this is a new course, create the course entry
                if course_id not in courses_dict:
                    courses_dict[course_id] = {
                        'id': course_id,
                        'subject': course_data.get('SubjectCode', subject),
                        'number': course_data.get('Number', ''),
                        'title': course_data.get('Title', ''),
                        'description': course_data.get('Description', ''),
                        'credits_min': course_data.get('MinimumCredits', 0),
                        'credits_max': course_data.get('MaximumCredits', 0),
                        'sections': []
                    }

                # Extract section information
                section_info = {
                    'id': section.get('Id', ''),
                    'section_number': section.get('Number', ''),
                    'crn': section.get('Synonym', ''),
                    'instructor': ', '.join(section.get('FacultyDisplay', [])) or 'TBA',
                    'available_seats': section.get('Available', 0),
                    'total_seats': section.get('Capacity', 0),
                    'waitlist_available': section.get('WaitlistAvailable', False),
                    'waitlisted': section.get('Waitlisted', 0),
                    'enrolled': section.get('Enrolled', 0),
                    'location': section.get('Location', 'TBA'),
                    'location_display': section.get('LocationDisplay', 'TBA'),
                    'delivery_method': 'TBD',  # Will be determined below
                    'meetings': [],
                    'meetings_display': section.get('MeetingsDisplay', []),
                    'start_date': section.get('StartDate', ''),
                    'end_date': section.get('EndDate', ''),
                }

                # Process meeting times
                formatted_meetings = section.get('FormattedMeetingTimes', [])
                has_online = False
                has_inperson = False
                physical_locations = []
                
                for meeting in formatted_meetings:
                    # Convert days array to day string
                    days_map = {1: 'M', 2: 'T', 3: 'W', 4: 'Th', 5: 'F', 6: 'S', 7: 'Su'}
                    days_str = ''.join([days_map.get(day, '') for day in meeting.get('Days', [])])

                    meeting_info = {
                        'days': days_str,
                        'start_time': meeting.get('StartTime', ''),
                        'end_time': meeting.get('EndTime', ''),
                        'start_time_display': meeting.get('StartTimeDisplay', ''),
                        'end_time_display': meeting.get('EndTimeDisplay', ''),
                        'days_display': meeting.get('DaysOfWeekDisplay', ''),
                        'building': meeting.get('BuildingDisplay', ''),
                        'room': meeting.get('RoomDisplay', ''),
                        'instructional_method': meeting.get('InstructionalMethodDisplay', ''),
                        'is_online': meeting.get('IsOnline', False)
                    }
                    section_info['meetings'].append(meeting_info)
                    
                    # Track delivery types
                    if meeting.get('IsOnline', False):
                        has_online = True
                    else:
                        has_inperson = True
                        # Collect physical locations
                        building = meeting.get('BuildingDisplay', '')
                        room = meeting.get('RoomDisplay', '')
                        if building and building not in ['Hybrid Instruction', 'TBA']:
                            location = f"{building} {room}".strip()
                            if location and location not in physical_locations:
                                physical_locations.append(location)
                
                # Determine delivery method
                if has_online and has_inperson:
                    section_info['delivery_method'] = 'Hybrid'
                    # For hybrid, include physical locations in the location field
                    if physical_locations:
                        section_info['hybrid_locations'] = physical_locations
                        section_info['physical_location'] = ', '.join(physical_locations)
                elif has_online:
                    section_info['delivery_method'] = 'Online'
                else:
                    section_info['delivery_method'] = 'In-Person'
                
                # For backward compatibility, set traditional fields from first meeting
                if section_info['meetings']:
                    first_meeting = section_info['meetings'][0]
                    section_info['days'] = first_meeting['days']
                    section_info['start_time'] = first_meeting['start_time']
                    section_info['end_time'] = first_meeting['end_time']
                    section_info['building'] = first_meeting['building']
                    section_info['room'] = first_meeting['room']
                    section_info['instruction_method'] = first_meeting['instructional_method']
                else:
                    section_info['days'] = ''
                    section_info['start_time'] = ''
                    section_info['end_time'] = ''
                    section_info['building'] = ''
                    section_info['room'] = ''
                    section_info['instruction_method'] = ''

                courses_dict[course_id]['sections'].append(section_info)

            # Convert dictionary to list
            courses = list(courses_dict.values())

            result = {
                'subject': subject,
                'term': term,
                'courses': courses,
                'total_courses': len(courses),
                'total_sections': sum(len(c['sections']) for c in courses),
                'fetched_at': datetime.now().isoformat()
            }

            with write_lock:
                self.course_progress['completed'] += 1
                self.course_metadata['parallelization']['successful_requests'] += 1

            return (term, subject, result)

        except Exception as e:
            with write_lock:
                self.course_progress['completed'] += 1
                self.course_progress['failed'].append(f"{subject}-{term}: {str(e)}")
                self.course_metadata['parallelization']['failed_requests'] += 1
            return (term, subject, None)

    def load_cached_course_data(self) -> bool:
        """Load previously cached course data if available"""
        if COURSE_CACHE_FILE.exists() and COURSE_METADATA_FILE.exists():
            try:
                with open(COURSE_CACHE_FILE, 'r') as f:
                    loaded_data = json.load(f)
                    self.course_data = defaultdict(dict, loaded_data)
                with open(COURSE_METADATA_FILE, 'r') as f:
                    self.course_metadata = json.load(f)
                
                # Ensure parallelization key exists
                if 'parallelization' not in self.course_metadata:
                    self.course_metadata['parallelization'] = {
                        'max_workers': self.max_workers,
                        'total_requests': 0,
                        'successful_requests': 0,
                        'failed_requests': 0
                    }
                
                return True
            except Exception as e:
                print(f"Error loading cached course data: {e}")
                return False
        return False

    def get_cached_terms(self) -> set:
        """Get set of terms we have in cached course data"""
        return set(self.course_data.keys()) if self.course_data else set()

    def is_historical_term(self, term: str) -> bool:
        """Check if a term is historical (older than current term)"""
        try:
            now = datetime.now()
            current_year = now.year
            current_month = now.month
            
            # Parse term
            year_str, semester = term.split('/')
            term_year = 2000 + int(year_str)
            
            # Determine if term is in the past
            if term_year < current_year:
                return True
            elif term_year == current_year:
                # Check semester within same year
                if semester == 'SP' and current_month > 5:  # Spring ends around May
                    return True
                elif semester == 'SU' and current_month > 8:  # Summer ends around August
                    return True
                # Fall never historical in same year
            
            return False
        except:
            return False

    def preserve_historical_data(self, terms_to_scrape: List[str]) -> Tuple[List[str], Dict[str, Any]]:
        """
        Identify historical terms to preserve if upstream fails
        Returns: (terms_to_attempt_scraping, preserved_historical_data)
        """
        cached_terms = self.get_cached_terms()
        preserved_data = {}
        terms_to_scrape_fresh = []
        
        print(f"Cached terms available: {sorted(cached_terms)}")
        
        for term in terms_to_scrape:
            if self.is_historical_term(term) and term in cached_terms:
                # This is historical data we should preserve if upstream fails
                preserved_data[term] = dict(self.course_data[term])
                print(f"Marking {term} for preservation (historical term with cached data)")
            
            # Always attempt to scrape, but we'll fall back to cache if it fails
            terms_to_scrape_fresh.append(term)
        
        return terms_to_scrape_fresh, preserved_data

    def scrape_all_courses(self, subjects: List[str] = None, terms: List[str] = None):
        """Scrape all course data using parallel processing with historical data preservation"""
        start_time = time.time()

        print("\n" + "="*70)
        print("STARTING COURSE SCRAPING")
        print("="*70)

        # Use provided lists or defaults
        subjects_to_scrape = subjects or ALL_SUBJECTS
        terms_to_scrape = terms or self.get_available_terms()

        print(f"Subjects: {len(subjects_to_scrape)}")
        print(f"Terms: {terms_to_scrape}")
        print(f"Max workers: {self.max_workers}")
        print("-" * 70)

        # Identify historical data to preserve
        terms_to_attempt, preserved_historical = self.preserve_historical_data(terms_to_scrape)

        # Calculate total combinations
        combinations = [(subject, term) for term in terms_to_attempt for subject in subjects_to_scrape]
        self.course_progress['total'] = len(combinations)
        self.course_metadata['parallelization']['total_requests'] = len(combinations)

        # Track which terms we successfully scraped vs preserved
        successfully_scraped_terms = set()
        failed_terms = set()

        # Initialize data structure - start with preserved historical data
        for term in terms_to_scrape:
            if term in preserved_historical:
                self.course_data[term] = preserved_historical[term]
                print(f"Pre-loaded historical data for {term}")
            else:
                self.course_data[term] = {}

        # Create thread pool and submit all tasks
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = []
            
            for subject, term in combinations:
                session = self.create_session()
                future = executor.submit(self.fetch_single_subject_term, subject, term, session)
                futures.append(future)

            # Process completed futures
            for future in as_completed(futures):
                term, subject, data = future.result()
                
                current_progress = self.course_progress['completed']
                total = self.course_progress['total']
                
                if data and data['total_courses'] > 0:
                    # Successfully got new data from upstream
                    self.course_data[term][subject] = data
                    successfully_scraped_terms.add(term)
                    print(f"[{current_progress}/{total}] {subject}-{term}: ✓ ({data['total_courses']} courses, {data['total_sections']} sections)")
                else:
                    # Failed to get data from upstream
                    failed_terms.add(term)
                    if data is None:
                        # Check if we have historical data to preserve
                        if term in preserved_historical and subject in preserved_historical[term]:
                            print(f"[{current_progress}/{total}] {subject}-{term}: ✗ (upstream failed, using cached data)")
                        else:
                            print(f"[{current_progress}/{total}] {subject}-{term}: ✗ (error, no cached data)")
                    else:
                        print(f"[{current_progress}/{total}] {subject}-{term}: - (no courses)")

        # Report on data preservation
        preserved_terms = set(preserved_historical.keys()) - successfully_scraped_terms
        if preserved_terms:
            print(f"\nHistorical data preservation:")
            for term in sorted(preserved_terms):
                subjects_count = len(preserved_historical[term])
                total_courses = sum(data.get('total_courses', 0) for data in preserved_historical[term].values())
                total_sections = sum(data.get('total_sections', 0) for data in preserved_historical[term].values())
                print(f"  {term}: Preserved {subjects_count} subjects, {total_courses} courses, {total_sections} sections")

        # Update metadata
        self.course_metadata['last_updated'] = datetime.now().isoformat()
        self.course_metadata['subjects_scraped'] = subjects_to_scrape
        self.course_metadata['terms_scraped'] = terms_to_scrape
        self.course_metadata['total_courses'] = sum(
            data['total_courses']
            for term_data in self.course_data.values()
            for data in term_data.values()
        )
        self.course_metadata['total_sections'] = sum(
            data['total_sections']
            for term_data in self.course_data.values()
            for data in term_data.values()
        )
        self.course_metadata['scrape_duration'] = time.time() - start_time

        # Add preservation metadata
        self.course_metadata['data_sources'] = {
            'freshly_scraped_terms': sorted(successfully_scraped_terms),
            'preserved_historical_terms': sorted(preserved_terms),
            'failed_terms': sorted(failed_terms - successfully_scraped_terms - preserved_terms)
        }

        print("-" * 70)
        print(f"Course scrape completed in {self.course_metadata['scrape_duration']:.1f} seconds")
        print(f"Total courses: {self.course_metadata['total_courses']}")
        print(f"Total sections: {self.course_metadata['total_sections']}")
        print(f"Successful requests: {self.course_metadata['parallelization']['successful_requests']}")
        print(f"Failed requests: {self.course_metadata['parallelization']['failed_requests']}")
        print(f"Freshly scraped terms: {len(successfully_scraped_terms)}")
        print(f"Preserved historical terms: {len(preserved_terms)}")
        
        if self.course_progress['failed']:
            print(f"\nFailed requests:")
            for failure in self.course_progress['failed'][:5]:
                print(f"  - {failure}")
            if len(self.course_progress['failed']) > 5:
                print(f"  ... and {len(self.course_progress['failed']) - 5} more")

    # ============================================================================
    # DATA SAVING METHODS
    # ============================================================================

    def save_program_data(self):
        """Save scraped program data to JSON files"""
        # Create data directory if it doesn't exist
        PROGRAM_DATA_DIR.mkdir(exist_ok=True)

        # Save main programs data
        with open(PROGRAMS_FILE, 'w') as f:
            json.dump(self.programs, f, indent=2)

        # Save metadata
        with open(PROGRAM_METADATA_FILE, 'w') as f:
            json.dump(self.program_metadata, f, indent=2)

        # Clean up progress file
        if PROGRAM_PROGRESS_FILE.exists():
            PROGRAM_PROGRESS_FILE.unlink()

        print(f"\nProgram data saved to {PROGRAM_DATA_DIR}/")
        print(f"- Programs file: {PROGRAMS_FILE}")
        print(f"- Metadata: {PROGRAM_METADATA_FILE}")

    def save_course_data(self):
        """Save scraped course data to JSON files"""
        # Create data directory if it doesn't exist
        COURSE_DATA_DIR.mkdir(exist_ok=True)

        # Convert defaultdict to regular dict for JSON serialization
        regular_dict = {k: dict(v) for k, v in self.course_data.items()}

        # Save main data
        with open(COURSE_CACHE_FILE, 'w') as f:
            json.dump(regular_dict, f, indent=2)

        # Save metadata
        with open(COURSE_METADATA_FILE, 'w') as f:
            json.dump(self.course_metadata, f, indent=2)

        # Also save individual term files for easier access
        for term, term_data in regular_dict.items():
            term_file = COURSE_DATA_DIR / f"courses_{term.replace('/', '_')}.json"
            with open(term_file, 'w') as f:
                json.dump(term_data, f, indent=2)

        print(f"\nCourse data saved to {COURSE_DATA_DIR}/")
        print(f"- Main file: {COURSE_CACHE_FILE}")
        print(f"- Metadata: {COURSE_METADATA_FILE}")
        print(f"- Individual term files: courses_*.json")


def main():
    parser = argparse.ArgumentParser(
        description='Unified scraper for College of the Desert programs and courses (parallelized)')
    
    # Mode selection
    parser.add_argument('--mode', choices=['both', 'programs', 'courses'], default='both',
                        help='What to scrape: both, programs only, or courses only (default: both)')
    
    # Program scraping options
    parser.add_argument('--program-limit', type=int,
                        help='Limit number of programs to scrape (for testing)')
    
    # Course scraping options
    parser.add_argument('--subjects', nargs='+',
                        help='Specific subjects to scrape (default: all)')
    parser.add_argument('--terms', nargs='+', 
                        help='Specific terms to scrape (default: current and next 2)')
    parser.add_argument('--quick', action='store_true',
                        help='Quick mode: only scrape a few subjects for testing')
    parser.add_argument('--include-past', type=int, default=1,
                        help='Number of past terms to include for courses (default: 1)')
    
    # General options
    parser.add_argument('--workers', type=int, default=10,
                        help='Number of parallel workers (default: 10)')

    args = parser.parse_args()

    scraper = UnifiedParallelScraper(max_workers=args.workers)

    print("\n" + "="*70)
    print("UNIFIED COLLEGE OF THE DESERT DATA SCRAPER")
    print("="*70)
    print(f"Mode: {args.mode.upper()}")
    print(f"Parallel workers: {args.workers}")
    print("="*70)

    # Load existing course data if needed
    if args.mode in ['both', 'courses']:
        if scraper.load_cached_course_data():
            last_updated = scraper.course_metadata.get('last_updated', 'Never')
            print(f"Existing course data found (last updated: {last_updated})")
            print()

    # Scrape programs if requested
    if args.mode in ['both', 'programs']:
        scraper.scrape_all_programs(limit=args.program_limit)
        scraper.save_program_data()

    # Scrape courses if requested
    if args.mode in ['both', 'courses']:
        # Determine what to scrape
        if args.quick:
            subjects = ['CIS', 'MATH', 'ENG', 'BIO', 'PSYC']
            print("Running in quick mode (5 subjects only)")
        else:
            subjects = args.subjects

        scraper.scrape_all_courses(subjects=subjects, terms=args.terms)
        scraper.save_course_data()

    print("\n" + "="*70)
    print("SCRAPING COMPLETED")
    print("="*70)
    
    if args.mode in ['both', 'programs']:
        print(f"\nPrograms: {scraper.program_metadata['total_programs']} programs scraped")
        print(f"  - {scraper.program_metadata['total_certificates']} certificates")
        print(f"  - {scraper.program_metadata['total_degrees']} degrees")
    
    if args.mode in ['both', 'courses']:
        print(f"\nCourses: {scraper.course_metadata['total_courses']} courses scraped")
        print(f"  - {scraper.course_metadata['total_sections']} total sections")
        print(f"  - {len(scraper.course_metadata.get('terms_scraped', []))} terms")
    
    print("\n" + "="*70)


if __name__ == "__main__":
    main()
