import datetime as dt

# note: do_get_num_lev0/1/2 don't have functionality for if instrument not used on that date...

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
    """
    Returns the number of lev1 files archived.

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

    if (utdate is not None):
        # get list of koaid with lev0 data
        koaids = get_lev0_koaids(utdate, instrument, rti1Db, rti2Db)

        # create place holders in in the query string to pass the values from the koaids list 
        placeholders = ', '.join(['%s'] * len(koaids))

        # query for lev1 koaids
        # return koaids that match the list that have lev2 data
        query = "select koaid from koa_status where \
                level=1 and koaid in ({})".format(placeholders)

        result1 = rti1Db.query(query, koaids)
        result2 = rti2Db.query(query, koaids)

        num = len(result1) + len(result2)

        output["num_lev1_files"] = num
    else:
        # if date is not given return 0 files (to match the functionality of do_get_lev0_files)
        output["num_lev1_files"] = 0

    return output


def do_get_num_lev2_files(utdate, instrument, rti1Db, rti2Db):
    """
    Returns the number of lev2 files archived.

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

    if (utdate is not None):
        # get list of koaid with lev0 data
        koaids = get_lev0_koaids(utdate, instrument, rti1Db, rti2Db)

        # create place holders in in the query string to pass the values from the koaids list 
        placeholders = ', '.join(['%s'] * len(koaids))

        # query for lev1 koaids
        # return koaids that match the list that have lev2 data
        query = "select koaid from koa_status where \
                level=2 and koaid in ({})".format(placeholders)

        result1 = rti1Db.query(query, koaids)
        result2 = rti2Db.query(query, koaids)

        num = len(result1) + len(result2)

        output["num_lev2_files"] = num
    else:
        # if date is not given return 0 files (to match the functionality of do_get_lev0_files)
        output["num_lev2_files"] = 0

    return output


def get_lev0_koaids(utdate, instrument, rti1Db, rti2Db):
    """ returns a list of all koaids with lev0 files used
        in get_lev1/lev2 files

    :param utdate: date of search
    :type utdate: str
    :param instrument: instrument used
    :type instrument: str
    :param rti1Db: database connection to RTI1
    :type rti1Db: class
    :param rti2Db: database connection to RTI2
    :type rti2Db: class
    :return: list of koaids
    :rtype: list
    """

    # finding koaid for lev0 files
    colVal = (utdate, utdate)
    query = "select koaid from koa_status where \
             date(utdatetime)>=%s and date(utdatetime)<=%s and \
             status='COMPLETE'"

    if instrument != "":
        query = f"{query} and instrument=%s"
        colVal = colVal + (instrument,)

    # lists of koaids with lev0 data [{'koaid':''}..]
    result1 = rti1Db.query(query, colVal)
    result2 = rti2Db.query(query, colVal)

    # extracting koaids from lev0 data
    koaids = [item['koaid'] for item in result1] + [item['koaid'] for item in result2]
        
    return koaids


def search_all_num(directory, keyword):
    """
    Returns the number of file names that have a keyword in them
    
    Input directory and keyword

    :param directory: the directory to search 
    :type directory: Path() (Posix) object
    :param keyword: the keyword to search in filenames
    :type keyword: str
    :return: number of filenames with keyword in them
    :rtype: int
    """

    keyword_files = []
    for file_path in directory.rglob('*'):
        if file_path.is_file() and keyword in file_path.name:
            keyword_files.append(file_path.name)

    return len(keyword_files)


def check_if_inst_used(directory, utdate):
    """
    Returns true or false if an instrument was used on a specific date

    Input directory and utdate

    :param directory: the directory of a specific instrument
    :type directory: Path() object
    :param utdate: date to check if instrument is used
    :type utdate: str 'yyymmdd'
    :return: true/false if the instrument was used
    :rtype: boolean
    """

    if (not(directory / utdate).exists()):
        not_used = True
    else:
        not_used = False

    return not_used
