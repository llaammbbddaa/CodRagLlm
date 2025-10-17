import json
import os
from datetime import datetime

def convert_course_json_to_text(json_file_path, output_dir="output"):
    """
    Convert JSON course catalog files to structured text files for RAG Vector DB
    
    Args:
        json_file_path (str): Path to the input JSON file
        output_dir (str): Directory to save the output text files
    """
    
    # Create output directory if it doesn't exist
    os.makedirs(output_dir, exist_ok=True)
    
    # Generate output filename
    base_name = os.path.splitext(os.path.basename(json_file_path))[0]
    output_file_path = os.path.join(output_dir, f"{base_name}Improved.txt")
    
    # Load JSON data
    with open(json_file_path, 'r', encoding='utf-8') as file:
        data = json.load(file)
    
    # Process and write to text file
    with open(output_file_path, 'w', encoding='utf-8') as output_file:
        # output_file.write(f"COURSE CATALOG EXTRACT\n")
        # output_file.write(f"Generated from: {json_file_path}\n")
        # output_file.write(f"Extraction Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
        # output_file.write("=" * 80 + "\n\n")
        
        # Process each subject
        for subject_code, subject_data in data.items():
            write_subject_section(output_file, subject_code, subject_data)
        
        print(f"Successfully converted {json_file_path} to {output_file_path}")

def write_subject_section(output_file, subject_code, subject_data):
    """Write a complete subject section to the output file"""
    
    output_file.write(f"SUBJECT: {subject_code} - ")
    output_file.write(f"Term: {subject_data.get('term', 'N/A')} - ")
    output_file.write(f"Total Courses: {subject_data.get('total_courses', 0)} - ")
    output_file.write(f"Total Sections: {subject_data.get('total_sections', 0)} - ")
    output_file.write(f"Fetched At: {subject_data.get('fetched_at', 'N/A')} - ")
    # output_file.write("-" * 60 + "\n\n")
    
    # Process each course in the subject
    for course in subject_data.get('courses', []):
        write_course_section(output_file, course)
        output_file.write("\n")
    
    # output_file.write("\n" + "=" * 80 + "\n\n")
    output_file.write("\n")

def write_course_section(output_file, course):
    """Write a complete course section to the output file"""
    
    # Course header and basic info
    output_file.write(f"COURSE: {course.get('subject', '')} {course.get('number', '')} - ")
    output_file.write(f"Title: {course.get('title', 'N/A')} - ")
    output_file.write(f"Course ID: {course.get('id', 'N/A')} - ")
    output_file.write(f"Credits: {course.get('credits_min', 'N/A')}")
    if course.get('credits_max'):
        output_file.write(f" - {course['credits_max']}")
    
    # Course description
    description = course.get('description', 'No description available.')
    output_file.write(f"Description: {description} - ")
    
    # Process sections for this course
    sections = course.get('sections', [])
    output_file.write(f"Sections Available: {len(sections)} - ")
    # output_file.write("-" * 40 + "\n")
    
    # Write each section
    for i, section in enumerate(sections, 1):
        write_section_details(output_file, section, i)
    

def write_section_details(output_file, section, section_num):
    """Write detailed section information"""
    
    output_file.write(f"  Section {section_num}: {section.get('section_number', 'N/A')} (CRN: {section.get('crn', 'N/A')}) - ")
    output_file.write(f"    Instructor: {section.get('instructor', 'TBA')} - ")
    output_file.write(f"    Enrollment: {section.get('enrolled', 0)}/{section.get('total_seats', 0)} "
                     f"(Available: {section.get('available_seats', 0)}) - ")
    
    # Waitlist information
    if section.get('waitlist_available', False):
        output_file.write(f"    Waitlist: {section.get('waitlisted', 0)} students - ")
    
    # Location and delivery method
    output_file.write(f"    Location: {section.get('location_display', section.get('location', 'N/A'))} - ")
    output_file.write(f"    Delivery: {section.get('delivery_method', 'N/A')} - ")
    
    # Meeting times and dates
    meetings = section.get('meetings', [])
    if meetings:
        output_file.write(f"    Schedule: - ")
        for meeting in meetings:
            write_meeting_details(output_file, meeting)
    
    # Date range
    output_file.write(f"    Dates: {section.get('start_date', 'N/A')} to {section.get('end_date', 'N/A')} - ")
    
    # output_file.write("    " + "-" * 30 + "\n")

def write_meeting_details(output_file, meeting):
    """Write meeting time details"""
    
    days = meeting.get('days_display', meeting.get('days', 'TBA'))
    start_time = meeting.get('start_time_display', 'TBA')
    end_time = meeting.get('end_time_display', 'TBA')
    building = meeting.get('building', '')
    room = meeting.get('room', '')
    
    meeting_line = f"      {days}"
    if start_time and end_time:
        meeting_line += f" {start_time} - {end_time}"
    if building and room:
        meeting_line += f" | {building} {room}"
    
    instructional_method = meeting.get('instructional_method', '')
    if instructional_method:
        meeting_line += f" ({instructional_method})"
    
    output_file.write(meeting_line + " - ")

def batch_convert_json_files(input_directory, output_directory="output"):
    """
    Convert all JSON files in a directory to text format
    
    Args:
        input_directory (str): Directory containing JSON files
        output_directory (str): Directory to save text files
    """
    
    if not os.path.exists(input_directory):
        print(f"Input directory {input_directory} does not exist")
        return
    
    json_files = [f for f in os.listdir(input_directory) if f.endswith('.json')]
    
    if not json_files:
        print(f"No JSON files found in {input_directory}")
        return
    
    for json_file in json_files:
        json_path = os.path.join(input_directory, json_file)
        try:
            convert_course_json_to_text(json_path, output_directory)
        except Exception as e:
            print(f"Error processing {json_file}: {str(e)}")

# Example usage
if __name__ == "__main__":
    # Convert a single file
    convert_course_json_to_text("/home/arshilegorky/Documents/programming/codragllm/scraping/course_data/courses_25_FA.json", "text_output")
    
    # Or convert all JSON files in a directory
    # batch_convert_json_files("json_courses", "text_output")
