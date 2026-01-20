from flask import Flask, jsonify, request, make_response
from flask_swagger_ui import get_swaggerui_blueprint
import datetime as dt
import json
from koa_functions import *
import db_conn
from os.path import isfile
import requests
from socket import gethostname
import yaml
from pathlib import *
import common

import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# ava's imports
import instrument, inst_deimos, inst_kcwi
from inst_deimos import DEIMOS
from inst_kcwi import KCWI



app = Flask(__name__)

def do_api_call(classCall):
    """
    Entry point for all routes
    """

    schedule = Koa(classCall)
    output = schedule.output
    del schedule
    response = make_response(output)
    response.headers["Content-Type"] = "application/json"
    return output

#---------------------------------------
# KOA Class
#---------------------------------------
class Koa:

    def __init__(self, classCall):
        """
        Initialize the class.  Instanciated from do_api_call().

        :param classCall: The route/function to execute.
        :type classCall: str
        :return: Nothing
        :rtyp: Nothing
        """

        if not isfile("config.live.ini"):
            print("Config file does not exist")
            return
        with open("config.live.ini") as f:
            self.config = yaml.safe_load(f)

        self.output = [{"status":"ERROR"}]

        # Connect to DB...            
        self.rti1Db = db_conn.db_conn("config.live.ini", "rti1")
        if self.rti1Db.error:
            self.output[0]["message"] = self.rti1Db.error
            return

        self.rti2Db = db_conn.db_conn("config.live.ini", "rti2")
        if self.rti2Db.error:
            self.output[0]["message"] = self.rti2Db.error
            self.rti1Db.close()
            return
        
        # Connect to Apis
        self.proposalsApi = self.config["api"]["proposals"] 
        self.hash = self.config["kpf-cc"]["hash"]

        # Execute the specified route
        call = getattr(self, classCall)
        self.output = call()

        # Close the database connection
        self.rti1Db.close()
        self.rti2Db.close()


    def check_access(self):
        """
        """

        semid = request.args.get("semid", None)
        test  = request.args.get("test", "")

        output = {}
        output["status"]  = "SUCCESS"
        output["message"] = ""
        output["semid"]   = semid

        if semid == None or len(semid) != 10:
            output["status"] = "UNSUCCESSFUL"
            output["message"] = "Invalid SEMID"
            return output

        try:
            access = {}
            access["api"]  = self.config["access"]["api"]
            if test == "1":
                access["api"]  = self.config["access"]["apitest"]
            access["user"] = self.config["access"]["user"]
            access["pwd"]  = self.config["access"]["pwd"]
        except:
            output["status"] = "UNSUCCESSFUL"
            output["message"] = "Data access API is not defined"
            return output

        return do_check_access(semid, access)

    def check_user_access(self):
        """
        """

        user = request.args.get("user", None)
        test  = request.args.get("test", "")

        output = {}
        output["status"]  = "SUCCESS"
        output["message"] = ""
        output["user"]   = user

        if user == None or " " in user:
            output["status"] = "UNSUCCESSFUL"
            output["message"] = "Invalid USER"
            return output

        try:
            access = {}
            access["api"]  = self.config["access"]["api"]
            if test == "1":
                access["api"]  = self.config["access"]["apitest"]
            access["user"] = self.config["access"]["user"]
            access["pwd"]  = self.config["access"]["pwd"]
        except:
            output["status"] = "UNSUCCESSFUL"
            output["message"] = "Data access API is not defined"
            return output

        return do_check_user_access(user, access)

    def get_num_lev0_files(self):
        """
        Returns the number of lev0 files archived.

        Input utdate (yyyymmdd) and instrument (HIRES), both optional

        :param request.args: Input request arguments.
        :type request.args: Dictionary
        :return: List of dictionaries with status for all active instrument.
        :rtype: list
        """

        telNr = 0

        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y%m%d")
        instrument = request.args.get("instrument", "").upper()
        
        keywords = []
        if instrument != "":
            if instrument in self.config["telnr"].keys():
                telNr = self.config["telnr"][instrument]
            if instrument in self.config.keys():
                keywords = self.config[instrument]

        return do_get_num_lev0_files(utdate, telNr, instrument, keywords, self.rti1Db, self.rti2Db)

    
    def get_num_lev1_files(self):
        """
        Returns the number of lev1 files archived.

        Input utdate (yyyymmdd) and instrument (HIRES), both optional

        :param request.args: Input request arguments.
        :type request.args: Dictionary
        :return: dictionary with values from database query
        :rtype: dict
        """

        # telescope number
        telNr = 0

        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y%m%d")
            
        # request instrument, can be None
        instrument = request.args.get("instrument", "").upper()

        # find specific telescope number from instrument if given
        if instrument != "" and instrument in self.config["telnr"].keys():
            telNr = self.config["telnr"][instrument]

        return do_get_num_lev1_files(utdate, telNr, instrument, self.rti1Db, self.rti2Db)


    def get_num_lev2_files(self):
        """
        Returns the number of lev2 files archived.

        Input utdate (yyyymmdd) and instrument (HIRES), both optional

        :param request.args: Input request arguments.
        :type request.args: Dictionary
        :return: dictionary with values from database query
        :rtype: dict
        """

        # telescope number
        telNr = 0

        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y%m%d")

        # request instrument, can be None
        instrument = request.args.get("instrument", "").upper()

        # find specific telescope number from instrument if given
        if instrument != "" and instrument in self.config["telnr"].keys():
            telNr = self.config["telnr"][instrument]

        return do_get_num_lev2_files(utdate, telNr, instrument, self.rti1Db, self.rti2Db)


    def get_num_keyword_files_drp(self):
        """
        Returns the number of file names with a matching keyword stored
        in DRPDATA, corresponding to the inputs given. Will search as 
        specific (high in an instrument directory) as it can.

        MUST BE GIVEN an instrument and keyword.

        Example: Given KCWI and date -> it will search all files in 
        k2drpdata/KCWI_DRP/utdate 

        But if given KCWI, date, level, color -> it will serach all files in 
        k2drpdata/KCWI_DRP/utdate/level/color

        :param request.args: Input request arguments.
        :return: dictionary of data from that instrument search
        :rtype: dict
        """

        # request for instrument
        instrument = request.args.get("instrument", "").upper()

        # request arguments, all can be None
        utdate     = request.args.get("utdate", None)  # yyyymmdd
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y%m%d")
        keyword    = request.args.get('keyword', None)
        level      = request.args.get("level", None)
        color      = request.args.get("color", "").upper()
        letter     = request.args.get("letter", "").upper()

        # creating instrument object
        if 'KCWI' in instrument:
            inst_instance = KCWI()


        elif 'DEIMOS' in instrument:
            inst_instance = DEIMOS()

        # if anything or nothing is entered for instrument -> message error
        else:
            message = "NO CORRECT INSTRUMENT GIVEN"
            return {"message": message, "number_of_keyword_files": 0, "status": "UNSUCCESSFUL"}

        # if no keyword -> message error
        if keyword == None:
            message = "NO KEYWORD GIVEN"
            return {"message": message, "number_of_keyword_files": 0, "status": "UNSUCCESSFUL"}

        # if the utdate is not in the right format (yyyymmdd) -> message error
        # check if date is the right format (yyyymmdd) if given
        if utdate is not None and not(is_valid_date(utdate)):
            message = "DATE IS WRONG FORMAT: YYYYMMMDD"
            return {"message": message, "number_of_keyword_files": 0, "status": "UNSUCCESSFUL"}


        return inst_instance.do_get_keyword_number_drp(inst_instance.name, keyword,utdate,level,color,letter)


    def get_image_type(self):
        """
        Gets all image types of .fits .fits.gz files for a certain day.

        :param request.args: Input request arguments.
        :return: dictionary {koaid: image type as str}  
        :rtype: dict
        """

        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y%m%d")

        instrument = request.args.get("instrument", "").upper()

        # creating instrument object
        if 'KCWI' in instrument:
            inst_instance = KCWI()

        elif 'DEIMOS' in instrument:
            inst_instance = DEIMOS()

        # if anything or nothing is entered for instrument -> message error
        else:
            message = "NO CORRECT INSTRUMENT GIVEN"
            return {"message": message, "status": "UNSUCCESSFUL"}

        # check if date is the right format (yyyymmdd) if given
        if (not(is_valid_date(utdate))):
            message = "DATE IS WRONG FORMAT: YYYYMMMDD"
            return {"message": message, "status": "UNSUCCESSFUL"}

        return inst_instance.do_get_image_type(utdate)

        
    def get_compare_keyword_koa_drp(self):
        """
        Compares number of keyword files in an instrument directory
        in drp and koa data for KCWI

        :param request.args: Input request arguments.
        :return: dictionary of number found and difference
        :rtype: dict
        """
        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y%m%d")
        
        # request keyword (icubes / icubed...) and level
        keyword    = request.args.get('keyword', None)
        level      = request.args.get("level", None)

        # creating instrument object
        if 'KCWI' in instrument:
            inst_instance = KCWI()

        elif 'DEIMOS' in instrument:
            inst_instance = DEIMOS()

        # if anything or nothing is entered for instrument -> message error
        else:
            message = "NO CORRECT INSTRUMENT GIVEN"
            return {"message": message, "status": "UNSUCCESSFUL"}

        # if no keyword -> message error
        if keyword == None:
            message = "NO KEYWORD GIVEN"
            return {"message": message, "status": "UNSUCCESSFUL"}

        # check if date is the right format (yyyymmdd) if given
        if utdate is not None and not(is_valid_date(utdate)):
            message = "DATE IS WRONG FORMAT: YYYYMMMDD"
            return {"message": message, "status": "UNSUCCESSFUL"}

        return inst_instance.do_get_compare_keyword_koa_drp(keyword,utdate,level)

    
    def get_schedule(self):
        url = self.config["api"]["sched"]
        hstdate = dt.datetime.utcnow() - dt.timedelta(days=1)
        hstdate = hstdate.strftime("%Y-%m-%d")
        instrumentStatus = requests.get(
                             f"{url}/getSchedule?date={hstdate}", 
                             verify=False)
        return instrumentStatus.json()


    def get_all_status(self):
        """
        Return status of all DRPs.

        :param request.args: Input request arguments
        :return: dictionary with instrument list and DRP status
        :rtype: dict
        """

        # request date, if None -> set to current date
        instrument = request.args.get("instrument", None)
        if not instrument:
            instrument = request.args.get("instr", None)

        output = do_get_all_status(instrument, self.config["telnr"], 
                                   self.get_schedule())

        if instrument != None:
            out = self.get_num_lev0_files()
            output["data"][instrument]["L0"] = out
            out = self.get_num_lev1_files()
            output["data"][instrument]["L1"] = out
            out = self.get_num_lev2_files()
            output["data"][instrument]["L2"] = out

        return output


    def get_drp_status(self):
        """
        Return status of all DRPs.

        :param request.args: Input request arguments
        :return: dictionary with instrument list and DRP status
        :rtype: dict
        """

        # request date, if None -> set to current date
        instrument = request.args.get("instrument", None)
        if not instrument:
            instrument = request.args.get("instr", None)
        
        return do_get_drp_status(instrument, self.config["telnr"],
                                 self.get_schedule())


    def get_monitor_status(self):
        """
        Return status of all instrument monitors, L0 and DRP.

        :param request.args: Input request arguments
        :return: dictionary with instrument list and monitor status
        :rtype: dict
        """

        # request date, if None -> set to current date
        instrument = request.args.get("instrument", None)
        if not instrument:
            instrument = request.args.get("instr", None)
        
        return do_get_monitor_status(instrument, self.config["telnr"],
                                     self.get_schedule())


    def tpx_status(self):
        """
        Update status for weather and HIRES DRP ingestions.
        Database table on vm-k1koarti.

        :param request.args: Input request arguments
        :return: dictionary with instrument list and monitor status
        :rtype: dict
        """

        instrument = request.args.get("instr", None)
        statusType = request.args.get("statusType", None)
        utdate = request.args.get("date", None)
        status = request.args.get("status", None)

        return do_tpx_status(self.rti1Db, instrument, utdate, statusType, status)
    
    def get_kpf_cc_prog_ids(self):
        """
        Return a list of KPF-CC progids for a given semester.

        :return: dictionary with list of progids and status
        :rtype: dict
        """

        semester = request.args.get("semester", None)
        valid_semester = common.verify_semester(semester)

        if semester is None :
            return {"status": "ERROR", "message": "semester parameter is required"}
        if not valid_semester[0]:
            return {"status": "ERROR", "message": valid_semester[2]}
        
        return do_get_kpf_cc_prog_ids(semester, self.proposalsApi, self.hash)


#---------------------------------------

#---------------------------------------
# KOA API Routes
#---------------------------------------

@app.route("/", methods=["GET"])
def home():
    """
    Just display an error
    """

    return {"status":"ERROR", "message":"something about usage"}

@app.route("/koa/checkAccess", methods=["GET"])
def check_access():
    return jsonify(do_api_call("check_access"))

@app.route("/koa/checkUserAccess", methods=["GET"])
def check_user_access():
    return jsonify(do_api_call("check_user_access"))

# routes to get number of level files
@app.route("/koa/getNumLev0Files", methods=["GET"])
def get_num_lev0_files():
    return jsonify(do_api_call("get_num_lev0_files"))

@app.route("/koa/getNumLev1Files", methods=["GET"])
def get_num_lev1_files():
    return jsonify(do_api_call("get_num_lev1_files"))

@app.route("/koa/getNumLev2Files", methods=["GET"])
def get_num_lev2_files():
    return jsonify(do_api_call("get_num_lev2_files"))

@app.route("/koa/getNumKeywordFilesDrp", methods=["GET"])
def get_num_keyword_files_drp():
    return jsonify(do_api_call("get_num_keyword_files_drp"))

@app.route("/koa/getImageType", methods=["GET"])
def get_imagetype():
    return jsonify(do_api_call("get_image_type"))

@app.route("/koa/getCompareKeywordKoaDrp", methods=["GET"])
def get_compare_keyword_koa_drp(): 
    return jsonify(do_api_call("get_compare_keyword_koa_drp"))

@app.route("/koa/getAllStatus", methods=["GET"])
def get_all_status():
    return jsonify(do_api_call("get_all_status"))

@app.route("/koa/getDrpStatus", methods=["GET"])
def get_drp_status():
    return jsonify(do_api_call("get_drp_status"))

@app.route("/koa/getMonitorStatus", methods=["GET"])
def get_monitor_status():
    return jsonify(do_api_call("get_monitor_status"))

@app.route("/koa/swagger.json", methods=["GET"])
def swagger():
    koa_api_path = "./koa_api.yaml"
    with open(koa_api_path, "r") as f:
        return jsonify(yaml.safe_load(f))

@app.route("/koa/tpxStatus", methods=["GET"])
def tpx_status():
    return jsonify(do_api_call("tpx_status"))


@app.route("/koa/getKpfCcProgIds", methods=["GET"])
def get_kpf_cc_prog_ids():
    return jsonify(do_api_call("get_kpf_cc_prog_ids"))

#---------------------------------------

if __name__ == "__main__":
    api = "koa"

    # Parse config file
    config = True
    if not isfile("config.live.ini"):
        print("Config file does not exist")
        config = False
    with open("config.live.ini") as f: config = yaml.safe_load(f)
    if api not in config.keys():
        print("API definition not in the configuration file")
        config = False
    if not config:
        exit()

    host  = gethostname()
    port  = config[api]["port"]
    debug = config[api]["debug"]

    # Configure Swagger UI
    SWAGGER_URL = f"/{api}/swagger"
#    API_URL = f"/{api}/swagger/{api}_api.yaml"
    API_URL = f"{api}_api.yaml"
    swaggerui_blueprint = get_swaggerui_blueprint(
        SWAGGER_URL,
        API_URL,
        config={"app_name":"KOA_API"}
    )
    app.register_blueprint(swaggerui_blueprint, url_prefix=SWAGGER_URL)

    # Start the Flask server
    app.run(host=host, port=port, debug=debug)

