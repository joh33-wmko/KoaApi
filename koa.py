from flask import Flask, jsonify, request
import datetime as dt
import json
from koa_functions import *
import db_conn
from os.path import isfile
import requests
from socket import gethostname
import yaml
from pathlib import *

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

        # Execute the specified route
        call = getattr(self, classCall)
        self.output = call()

        # Close the database connection
        self.rti1Db.close()
        self.rti2Db.close()


    def get_num_lev0_files(self):
        """
        Returns the number of lev0 files archived.

        Input utdate (yyyy-mm-dd) and instrument (HIRES), both optional

        :param request.args: Input request arguments.
        :type request.args: Dictionary
        :return: List of dictionaries with status for all active instrument.
        :rtype: list
        """

        telNr = 0

        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y-%m-%d")
        instrument = request.args.get("instrument", "").upper()
        
        if instrument != "" and instrument in self.config["telnr"].keys():
            telNr = self.config["telnr"][instrument]

        return do_get_num_lev0_files(utdate, instrument, self.rti1Db, self.rti2Db)

    
    def get_num_lev1_files(self):
        """
        Returns the number of lev1 files archived.

        Input utdate (yyyy-mm-dd) and instrument (HIRES), both optional

        :param request.args: Input request arguments.
        :type request.args: Dictionary
        :return: List of dictionaries with status for all active instrument.
        :rtype: list
        """

        # telescope number
        telNr = 0

        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y-%m-%d")

        # request instrument, can be None
        instrument = request.args.get("instrument", "").upper()

        # find specific telescope number from instrument if given
        if instrument != "" and instrument in self.config["telnr"].keys():
            telNr = self.config["telnr"][instrument]

        return do_get_num_lev1_files(utdate, instrument, self.rti1Db, self.rti2Db)


    def get_num_lev2_files(self):
        """
        Returns the number of lev2 files archived.

        Input utdate (yyyy-mm-dd) and instrument (HIRES), both optional

        :param request.args: Input request arguments.
        :type request.args: Dictionary
        :return: List of dictionaries with status for all active instrument.
        :rtype: list
        """

        # telescope number
        telNr = 0

        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y-%m-%d")

        # request instrument, can be None
        instrument = request.args.get("instrument", "").upper()
        # find specific telescope number from instrument if given
        if instrument != "" and instrument in self.config["telnr"].keys():
            telNr = self.config["telnr"][instrument]

        return do_get_num_lev2_files(utdate, instrument, self.rti1Db, self.rti2Db)


    def get_num_keyword_files_k2drp(self):
        """
        Returns the number of file names with a matching keyword in them in K2DRPDATA

        :return: dictionary of data from that instrument search
        :rtype: dict
        """

        # request for instrument
        instrument = request.args.get("instrument", "").upper()

        # request arguments, all can be None
        utdate     = request.args.get("utdate", None)        
        keyword    = request.args.get('keyword', None)
        level      = request.args.get("level", None)
        color      = request.args.get("color", "").upper()
        letter     = request.args.get("letter", "").upper()

        # change date into directory format (no dashes)
        if utdate is not None:
            utdate = utdate.replace('-','')

        # creating instrument object
        if 'KCWI' in instrument:
            inst_instance = KCWI()
            letter = None
        elif 'DEIMOS' in instrument:
            inst_instance = DEIMOS()
            level = 2
            color = None
        # if anything or nothing is entered for instrument -> return error
        else:
            message = "NO CORRECT INSTRUMENT GIVEN"
            return {"message": message, "number of keyword files": 0}

         # if no keyword or instrument, cannot call function -> return error
        if keyword == None:
            message = "NO KEYWORD GIVEN"
            return {"message": message, "number of keyword files": 0}


        return inst_instance.do_get_keyword_number_k2drp(self.name, keyword,utdate,level,color,letter)


    def get_imtype(self):
        """
        Gets all image types of .fits .fits.gz files for a certain day for KCWI

        :return: dictionary {koaid: image type}
        :rtype: dict
        """

        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y-%m-%d")

        # creating KCWI object
        inst_instance = KCWI()

        # calling KCWI object function
        return inst_instance.get_imagetype(utdate)

        
    def get_compare_keyword_koa_drp(self):
        """
        Compares number of keyword files in an instrument directory
        in k2drp and k2koa data for KCWI

        :return: dictionary of number found and difference
        :rtype: dict
        """
        # request date, if None -> set to current date
        utdate     = request.args.get("utdate", None)
        if utdate == None:
            utdate = dt.datetime.utcnow().strftime("%Y-%m-%d")
        
        # request keyword (icubes / icubed...) and level
        keyword    = request.args.get('keyword', None)
        level      = request.args.get("level", None)

        # creating KCWI object
        inst_instance = KCWI()

        return inst_instance.do_get_compare_keyword_koa_drp(keyword,utdate,level)

    
    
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

@app.route("/koa/getNumKeywordFilesK2drp", methods=["GET"])
def get_num_keyword_files_k2drp():
    return jsonify(do_api_call("get_num_keyword_files_k2drp"))

@app.route("/koa/getImType", methods=["GET"])
def get_imtype():
    return jsonify(do_api_call("get_imtype"))

@app.route("/koa/getCompareKeywordKoaDrp", methods=["GET"])
def get_compare_keyword_koa_drp(): 
    return jsonify(do_api_call("get_compare_keyword_koa_drp"))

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

    # Start the Flask server
    app.run(host=host, port=port, debug=debug)

