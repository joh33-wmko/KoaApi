import datetime as dt
import requests

def do_check_access(semid, access):
    """
    """

    output = {}
    output["status"]  = "SUCCESS"
    output["semid"]   = semid
    output["message"] = ""

    params = {}
    params["request"] = "GET_USERS_WITH_ACCESS"
    params["semid"]   = semid

    url  = access["api"]
    user = access["user"]
    pwd  = access["pwd"]

    data = requests.get(url, params=params, auth=(user, pwd))
    try:
        output["access"] = data.json()["response"]["detail"]
    except:
        output["status"]  = "UNSUCCESSFUL"
        output["message"] = "Bad return from access API"

    return output


def do_check_user_access(user, access):
    """
    """

    output = {}
    output["status"]  = "SUCCESS"
    output["user"]    = user
    output["message"] = ""

    params = {}
    params["request"] = "GET_SEMIDS_PER_USER"
    params["user"]    = user

    url  = access["api"]
    user = access["user"]
    pwd  = access["pwd"]

    data = requests.get(url, params=params, auth=(user, pwd))
    try:
        output["koaid"] = data.json()["response"]["user_koaid"]
        output["access"] = data.json()["response"]["detail"]
    except:
        output["status"]  = "UNSUCCESSFUL"
        output["message"] = "Bad return from access API"

    return output


def do_get_num_lev0_files(utdate, instrument, rti1Db, rti2Db):
    """
    Returns the number of lev0 files archived.

    Input utdate (yyyymmdd) and instrument (HIRES), both optional

    :param utdate: The utdate to search
    :type utdate: str (YYYYMMDD)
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
    """
    Returns the number of lev1 files archived.

    Input utdate (yyyymmdd) and instrument (HIRES), both optional

    :param utdate: The utdate to search
    :type utdate: str (YYYYMMDD)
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

    if (utdate is not None):
        # get list of koaid with lev0 data
        koaids = get_lev0_koaids(utdate, instrument, rti1Db, rti2Db)

        # create place holders in in the query string to pass the values from the koaids list 
        placeholders = ', '.join(['%s'] * len(koaids))

        # query for lev1 koaids
        # return koaids that match the list that have lev2 data
        query = "select koaid from koa_status where \
                level=1 and koaid in ({})".format(placeholders)

        # query RTI1 and RTI2
        result1 = rti1Db.query(query, koaids)
        result2 = rti2Db.query(query, koaids)

        # the length of the list of KOAIDS with lev1 data
        num = len(result1) + len(result2)

        output["num_lev1_files"] = num
    else:
        # if date is not given return 0 files (to match the functionality of do_get_lev0_files)
        output["num_lev1_files"] = 0

    return output


def do_get_num_lev2_files(utdate, instrument, rti1Db, rti2Db):
    """
    Returns the number of lev2 files archived.

    Input utdate (yyyymmdd) and instrument (HIRES), both optional

    :param utdate: The utdate to search
    :type utdate: str (YYYYMMDD)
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

    if (utdate is not None):

        # get list of koaid with lev0 data
        koaids = get_lev0_koaids(utdate, instrument, rti1Db, rti2Db)

        # create place holders in in the query string to pass the values from the koaids list 
        placeholders = ', '.join(['%s'] * len(koaids))

        # query for lev2 koaids
        # return koaids that match the list that have lev2 data
        query = "select koaid from koa_status where \
                level=2 and koaid in ({})".format(placeholders)

        # query RTI1 and RTI2
        result1 = rti1Db.query(query, koaids)
        result2 = rti2Db.query(query, koaids)

        # the length of the list of KOAIDS with lev2 data
        num = len(result1) + len(result2)

        output["num_lev2_files"] = num

    else:
        # if date is not given return 0 files 
        output["num_lev2_files"] = 0

    return output


def get_lev0_koaids(utdate, instrument, rti1Db, rti2Db):
    """ 
    Returns a list of all KOAIDS with lev0 files.
    
    Function is used in get_lev1/lev2 files to first find the KOAIDS to search with.

    Inputs: utdate, instrument, rti1 database object, rti2 database object

    :param utdate: date of search ('yyyymmdd')
    :type utdate: str
    :param instrument: instrument used ('KCWI')
    :type instrument: str
    :param rti1Db: database connection to RTI1
    :type rti1Db: class
    :param rti2Db: database connection to RTI2
    :type rti2Db: class
    :return: list of KOAIDS
    :rtype: list
    """

    # setting up initial query to find all KOAIDs with lev0 data that are complete
    colVal = (utdate, utdate)
    query = "select koaid from koa_status where \
             date(utdatetime)>=%s and date(utdatetime)<=%s and \
             status='COMPLETE'"

    # instrument is give -> add filter to query
    if instrument != "":
        query = f"{query} and instrument=%s"
        colVal = colVal + (instrument,)

    # query RTI1 and RTI2
    result1 = rti1Db.query(query, colVal)
    result2 = rti2Db.query(query, colVal)

    # extracting koaids from lev0 data
    koaids = [item['koaid'] for item in result1] + [item['koaid'] for item in result2]
        
    # returning a list with KOAIDS    
    return koaids


def search_all_num(directory, keyword):
    """
    Returns the number of files in a given directory (and subdirectories) that contain
    a specific keyword in their filenames.
    
    Input directory and keyword ('icubes')

    Uses the pathlib Path import

    :param directory: the directory to search 
    :type directory: Path() (Posix) object
    :param keyword: the keyword to search in filenames
    :type keyword: str
    :return: number of filenames with keyword in them
    :rtype: int
    """

    # list to store the names of files that contain the keyword
    keyword_files = []

    # recursivly search everything in directory (rglob(*))
    for file_path in directory.rglob('*'):

        # if the path is a file and the keyword is in the file name
        if file_path.is_file() and keyword in file_path.name:

            # add file name to the list
            keyword_files.append(file_path.name)

    # returning the number of files found (int)
    return len(keyword_files)


def is_valid_date(date):    
    """
    Checks if a specific date string is of the format 'yyyymmdd',
    No dahes, dots, or anything but numbers.

    :param date: date to check
    :type date: str
    :return: if the date given is valid or not
    :rtype: boolean
    """

    # value to return initital value of True
    is_valid = True 

    # if date does not have 8 characters -> not valid
    if len(date) != 8:
        is_valid = False

    # if date has non-numeric characters -> not valid
    if not date.isdigit():
        is_value = False

    return is_valid







