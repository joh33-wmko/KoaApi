import datetime as dt
import requests
import subprocess as sp

def do_tpx_status(rti1Db, instrument=None, utdate=None, 
                  statusType=None, status=None):
    
        if not instrument or not statusType or not utdate or not status:
            return {"status":"UNSUCCESSFUL", "message":"Missing parameters"}
        
        try:
            test = dt.datetime.strptime(utdate, "%Y-%m-%d")
        except:
            message = "DATE IS WRONG FORMAT: YYYY-MM-DD"
            return {"message": message, "status": "UNSUCCESSFUL"}

        if statusType not in ["weather", "lev1"]:
            return {"status":"UNSUCCESSFUL", "message":"Invalid status type"}
        
        if instrument not in ["HIRES", "weather"]:
            return {"status":"UNSUCCESSFUL", "message":"Invalid instrument"}
        
        if status not in ["DONE", "ERROR"]:
            return {"status":"UNSUCCESSFUL", "message":"Invalid status"}
        
        output = {}
        output["status"]     = "SUCCESS"
        output["instr"]      = instrument
        output["utdate"]     = utdate
        output["statusType"] = statusType
        output["status"]     = status
        output["message"]    = ""

        if instrument == "HIRES":
            ingestTime = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d %H:%M")
            query = "update koatpx set lev1_stat=%s, lev1_time=%s where utdate=%s and instr=%s"
            colVal = (status, ingestTime, utdate, instrument, )
        elif instrument == "weather":
            ingestTime = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d %H:%M:%S")
            query = "update koawx set wx_complete=%s where utdate=%s"
            colVal = (ingestTime, utdate, )

        rti1Db.query(query, colVal)

        return output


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

    output["url"] = url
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

    output["url"] = url
    data = requests.get(url, params=params, auth=(user, pwd))
    try:
        output["koaid"]  = data.json()["response"]["user_koaid"]
        output["keckid"] = data.json()["response"]["user_keckid"]
        output["access"] = data.json()["response"]["detail"]
    except:
        output["status"]  = "UNSUCCESSFUL"
        output["message"] = "Bad return from access API"

    return output


def do_get_num_lev0_files(utdate, telnr, instrument, rti1Db, rti2Db):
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
    query = "select substring_index(ofname, '/', -1) as ofname,semid,\
             koaid,level,status,koaimtyp,status_code,utdatetime,\
             ipac_response_time as archive_time from koa_status where \
             date(utdatetime)>=%s and date(utdatetime)<=%s"

    if instrument != "":
        if "GUIDER" in instrument:
            instrument = "GUIDER"
        query = f"{query} and instrument=%s"
        colVal = colVal + (instrument,)

    query = f"{query} order by creation_time desc"

    result1 = []
    if telnr != 2:
        result1  = rti1Db.query(query, colVal)
    result2 = []
    if telnr != 1:
        result2  = rti2Db.query(query, colVal)
    both     = list(result1) + list(result2)
    complete = [i for i in both if i["status"] == "COMPLETE"]

    output["data"] = both

    num = len(complete)

    output["L0_Data_Ingestions"] = num
    output["L0_Data_Queued"]     = len(both) - num
    try:
        koaid    = complete[0]["koaid"]
        koaimtyp = complete[0]["koaimtyp"]
        output["L0_Last_File_Ingested"] = f"{koaid} ({koaimtyp})"
    except:
        output["L0_Last_File_Ingested"] = "none"

    return output


def do_get_num_lev1_files(utdate, telnr, instrument, rti1Db, rti2Db):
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
#        koaids = get_lev0_koaids(utdate, telnr, instrument, rti1Db, rti2Db)

        # create place holders in in the query string to pass the values from the koaids list 
#        placeholders = ', '.join(['%s'] * len(koaids))

        # query for lev1 koaids
        # return koaids that match the list that have lev2 data
#        query = "select koaid,status from koa_status where \
#                level=1 and koaid in ({}) \
#                order by creation_time desc".format(placeholders)
        colVal = (utdate, utdate)
        query = "select substring_index(k2.ofname, '/', -1) as ofname,\
                 k1.koaid,k1.level,k1.status,k2.semid,k2.koaimtyp,\
                 k1.status_code,k2.utdatetime,\
                 k1.ipac_response_time as archive_time \
                 from koa_status k1 left join koa_status k2 \
                 on k1.koaid=k2.koaid where k1.level=1 and k2.level=0 and \
                 date(k2.utdatetime)>=%s and date(k2.utdatetime)<=%s"

        if instrument != "":
            query = f"{query} and k2.instrument=%s"
            colVal = colVal + (instrument,)

        query = f"{query} order by k2.utdatetime desc"

        # query RTI1 and RTI2
        result1 = []
        if telnr != 2:
            result1  = rti1Db.query(query, colVal) #koaids)
        result2 = []
        if telnr != 1:
            result2  = rti2Db.query(query, colVal) #koaids)
        both     = list(result1) + list(result2)
        complete = [i for i in both if i["status"] == "COMPLETE"]

        output["data"] = both

        # the length of the list of KOAIDS with lev1 data
        num = len(complete)
    else:
        # if date is not given return 0 files (to match the functionality of do_get_lev0_files)
        num = 0
        output["data"] = []


    output["L1_Data_Ingestions"] = num
    output["L1_Data_Queued"]     = len(both) - num

    koaid = ""
    if num > 0:
        try:
            koaid = (list(result1) + list(result2))[0]["koaid"]
        except:
            koaid = "none"

    output["L1_Last_File_Ingested"] = koaid

    return output


def do_get_num_lev2_files(utdate, telnr, instrument, rti1Db, rti2Db):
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
#        koaids = get_lev0_koaids(utdate, telnr, instrument, rti1Db, rti2Db)

        # create place holders in in the query string to pass the values from the koaids list 
#        placeholders = ', '.join(['%s'] * len(koaids))

        # query for lev2 koaids
        # return koaids that match the list that have lev2 data
#        query = "select koaid,status,status_code from koa_status where \
#                level=2 and koaid in ({}) \
#                order by creation_time desc".format(placeholders)
        colVal = (utdate, utdate)
        query = "select substring_index(k2.ofname, '/', -1) as ofname,\
                 k1.koaid,k1.level,k1.status,k2.semid,k2.koaimtyp,\
                 k1.status_code,k2.utdatetime,\
                 k1.ipac_response_time as archive_time \
                 from koa_status k1 left join koa_status k2 \
                 on k1.koaid=k2.koaid where k1.level=2 and k2.level=0 and \
                 date(k2.utdatetime)>=%s and date(k2.utdatetime)<=%s"

        if instrument != "":
            query = f"{query} and k2.instrument=%s"
            colVal = colVal + (instrument,)

        query = f"{query} order by k2.utdatetime desc"

        # query RTI1 and RTI2
        result1 = []
        if telnr != 2:
            result1  = rti1Db.query(query, colVal) #koaids)
        result2 = []
        if telnr != 1:
            result2  = rti2Db.query(query, colVal) #koaids)
        both     = list(result1) + list(result2)
        complete = [i for i in both if i["status"] == "COMPLETE"]

        output["data"] = both

        # the length of the list of KOAIDS with lev2 data
        num = len(complete)

    else:
        # if date is not given return 0 files 
        num = 0
        output["data"] = []

    output["L2_Data_Ingestions"] = num
    output["L2_Data_Queued"]     = len(both) - num

    koaid = ""
    if num > 0:
        try:
            koaid = (list(result1) + list(result2))[0]["koaid"]
        except:
            koaid = "none"

    output["L2_Last_File_Ingested"] = koaid

    return output


def get_lev0_koaids(utdate, telnr, instrument, rti1Db, rti2Db):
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
    result1 = []
    if telnr != 2:
        result1 = rti1Db.query(query, colVal)
    result2 = []
    if telnr != 1:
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


def do_get_all_status(instrument, instrumentList, schedule):
    """
    Returns a dictionary with the current status for both instrument monitors
    and DRPs.

    :param instrument: instrument to search (default all)
    :type instrument: str
    :return: dictionary
    :rtype: dict
    """

    rtiStatus = do_get_monitor_status(instrument, instrumentList)
    drpStatus = do_get_drp_status(instrument, instrumentList)

    combined = rtiStatus
    for instr in drpStatus["data"]:
        instrCheck = "NIRSP" if instr.startswith("NIRSP") else instr
        test = [i for i in schedule if instrCheck in i["Instrument"]]
        if len(test) > 0 or "GUIDER" in instr:
            rtiStatus["data"][instr]["scheduled"] = "YES"

        for entry in drpStatus["data"][instr]["data"]:
            rtiStatus["data"][instr]["data"].append(entry)

    return rtiStatus


def do_get_monitor_status(instrument, instrumentList):
    """
    Returns a dictionary with the current status of all instrument monitors.

    :param instrument: instrument to search (default all)
    :type instrument: str
    :return: dictionary
    :rtype: dict
    """

    msg = "RTI monitor status from rtiproc dispatcher"
    output = {"status":"SUCCESS", "message":msg, "data":{}}

    # Get list of all keywords
    keywords = get_keyword_list("rtiproc", ["PSQ"])

    output["data"] = get_keyword_values("rtiproc",
                                        keywords,
                                        instrument, 
                                        instrumentList)

    return output


def do_get_drp_status(instrument, instrumentList):
    """
    Returns a dictionary with the current status of all instrument DRPs.

    :param instrument: instrument to search (default all)
    :type instrument: str
    :return: dictionary
    :rtype: dict
    """

    msg = "DRP status from drpproc dispatcher"
    output = {"status":"SUCCESS", "message":msg, "data":{}}

    # Get list of all keywords
    keywords = get_keyword_list("drpproc", ["PSQ"])

    output["data"] = get_keyword_values("drpproc",
                                        keywords,
                                        instrument, 
                                        instrumentList)

    return output


def get_keyword_values(service, keywords, instrument, instrumentList):
    """
    Returns a dictionary with keyword values for the supplied keywords,
    sorted by instrument, if provided.

    :param service: KTL service for keywords
    :type service: list
    :param keywords: list of keywords
    :type keywords: list
    :param instrument: instrument to search
    :type instrument: string
    :param instrumentList: list of active instruments
    :type instrumentList: list
    :return: list of dict
    :rtype: list
    """

    # Retrieve all keyword values and store in a dictionary
    cmd = ["/kroot/rel/default/bin/show", "-terse", "-s", service]
    cmd.extend(keywords)
    p = sp.Popen(cmd, stdout=sp.PIPE)
    out, err = p.communicate()
    p.wait()
    out = out.decode("utf-8").split()
    values = {}
    for num, key in enumerate(keywords):
        values[key] = out[num].strip()

    temp = {}
    for instr in instrumentList:
        if instrument and instr != instrument:
            continue
        temp[instr] = {"scheduled":"NO", "data":[]}

        keys = [i for i in keywords if instr in i]

        for key in keys:
            if "DATABASE" in key:
                continue

            if "DRP" not in key:
                dtype = "L0_MONITOR"
            else:
                if "_DRP" in key:
                    dtype = "DRP_MONITOR"
                elif "DRPL1" in key:
                    dtype = "L1_DRP"
                elif "DRPL2" in key:
                    dtype = "L2_DRP"
                elif "DRP_" in key:
                    dtype = "L2_DRP"
                    if service == "rtiproc":
                        dtype = "L1_DRP"

            temp[instr]["data"].append({"keyword":key, 
                                        "value":values[key],
                                        "source":service,
                                        "type":dtype}
                                      )

    return temp


def get_keyword_list(service, searchString=[]):
    """
    Will return a list of keywords in the provided service.
    'search' is used to refine the list.

    :param service: KTL service name
    :type service: str
    :param searchString: list of strings to filter keywords
    :type searchString: list
    :return: list
    :rtype: list
    """

    keywords = []

    cmd = ["/kroot/rel/default/bin/show", "-s", service, "keywords"]

    p = sp.Popen(cmd, stdout=sp.PIPE)
    out, err = p.communicate()
    p.wait()

    out = out.decode("utf-8")
    out = out.split("\n")
    for i in out:
        out2 = i.split(" ")
        keywords.append(out2[0])

    for key in searchString:
        keywords = [i for i in keywords if key in i]

    return keywords


def do_get_kpf_cc_prog_ids(semester, proposalsApi, hash):
    """
    Returns a list of KPF-CC program IDs for a given semester.

    :param semester: The semester (YYYY[A,B])
    :type semester: str
    :param proposalsApi: The proposals API URL
    :type proposalsApi: str
    :param hash: authentication hash for kpc-cc routes
    :type hash: str
    :return: dict with progids
    :rtype: dict
    """

    output = {}
    output["status"]     = "SUCCESS"
    output["semester"]   = semester
    output["message"]    = ""

    params = {}
    params["semester"] = semester
    params["hash"]     = hash

    url  = proposalsApi + '/getKPFObservingBlock'

    response = requests.get(url, params=params)

    if response.status_code != 200:
        output["status"]  = "ERROR"
        output["message"] = f"Bad return from proposals API: {response.status_code}"
        return output
    
    obs = response.json()

    # only need to return progids
    prog_ids = [p["progid"] for p in obs if "progid" in p]
    output["progids"] = list(set(prog_ids)) # unique only
    return output

