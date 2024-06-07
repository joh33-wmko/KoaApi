import datetime as dt

def do_get_num_lev0_files(utdate, instrument, rti1Db, rti2Db):
    """
    Returns the number of lev0 files archived.

    Input utdate (yyyy-mm-dd) and instrument (HIRES), both optional

    :param utdate: The utdate to search
    :type utdate: str (YYYY-MM-DD)
    :param instrument: The instrument to search
    :type instrument: str
    :param rti1Bb: Database connection object for RTI1
    :type rti1Db: class
    :param rti2Bb: Database connection object for RTI2
    :type rti2Db: class
    :return: Dictionary with results
    :rtype: dict
    """

    output = {}
    output["status"]     = "SUCCESS"
    output["utdate"]     = utdate
    output["instrument"] = instrument
    output["message"]    = ""

    colVal = (utdate, utdate)
    query = "select koaid from koa_status where \
             date(utdatetime)>=%s and date(utdatetime)<=%s and \
             status='COMPLETE'"

    if instrument != "":
        query = f"{query} and instrument=%s"
        colVal = colVal + (instrument,)

    result1 = rti1Db.query(query, colVal)
    result2 = rti2Db.query(query, colVal)

    num = len(result1) + len(result2)

    output["num_lev0_files"] = num

    return output


def do_get_num_lev1_files(utdate, instrument, rti1Db, rti2Db):
    pass

def do_get_num_lev2_files(utdate, instrument, rti1Db, rti2Db):
    pass


def search_all_num(directory, keyword):
    '''
    Returns the number of file names that have a keyword in them
    
    Input directory and keyword

    :param directory: the directory to search 
    :type directory: Path() (Posix) object
    :param keyword: the keyword to search in filenames
    :type keyword: str
    :return: number of filenames with keyword in them
    :rtype: int
    '''

    keyword_files = []
    for file_path in directory.rglob('*'):
        if file_path.is_file() and keyword in file_path.name:
            keyword_files.append(file_path.name)

    return len(keyword_files)

# sends a boolean value if the instrument was used on a specific date
def check_if_inst_used(directory, utdate):
    '''
    Returns true or false if an instrument was used on a specific date

    Input directory and utdate

    :param directory: the directory of a specific instrument
    :type directory: Path() object
    :param utdate: date to check if instrument is used
    :type utdate: str 'yyymmdd'
    :return: true/false if the instrument was used
    :rtype: boolean
    '''

    if (not(directory / utdate).exists()):
        not_used = True
    else:
        not_used = False

    return not_used
