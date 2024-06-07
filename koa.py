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


    def get_helloname(self):
        
        name = request.args.get("name", None)

        if name == None:
            name = "Ava"
            age = request.args.get('age', None)
            if age == None:
                age = 24

        return f'Hello {name} I am {age} years old!'



    def get_num_keyword_files(self):

         # request for instrument 
         instrument = request.args.get('instrument',None)
         if instrument == None:
             instrument = 'KCWI-red'

         # request keyword to search
         keyword    = request.args.get('keyword', None)
         if keyword == None:
             keyword = 'icube'

         # request date
         utdate     = request.args.get("utdate", None)
         # if utdate == None:
             # utdate = dt.datetime.utcnow().strftime("%Y%m%d")
         
         # request level of data
         level      = request.args.get("level", None)
         if '1' in level:
             level = "lev1"
         elif '2' in level:
             level = "lev2"
         elif '0' in level:
             level = 'lev0'
         
         # request letter?
         letter   = request.args.get('letter', None)

         # request QA/Master/Science?
         # qualifier  = request.args.get('qualifier', None)
         
         # standard values
         message    = 'no issues...'
         num_keyword_files = 0

         base_directory = Path('/k2drpdata')
        
         # KCWI
         if ('KCWI' in instrument or 'kcwi' in instrument):
             directory = base_directory / 'KCWI_DRP'

             if (utdate == None):
                 level = None
                 message = 'searched all areas...'
                 num_keyword_files = search_all_num(directory, keyword)
             elif (not (directory / utdate).exists()):
                 message = 'KCWI not used that night'
                 level = None
             elif (level == None):
                 num_keyword_files = search_all_num((directory / utdate), keyword)
             elif(('blue' in instrument or 'BLUE' in instrument) and (directory / utdate / level / 'blue').exists()):
                 num_keyword_files = search_all_num((directory / utdate / level / 'blue'), keyword)
             elif(('red' in instrument or 'RED' in instrument) and (directory / utdate / level / 'red'). exists()):
                 num_keyword_files = search_all_num((directory / utdate / level / 'red'), keyword)
             elif((not(directory / utdate / level / 'blue').exists()) and ('red' in instrument or 'RED' in instrument)):
                 message = 'only blue used that night'
                 level = None
             elif((not(directory / utdate / level / 'blue').exists()) and ('blue' in instrument or 'BLUE' in instrument)):
                 num_keyword_files = search_all_num((directory / utdate / level), keyword)
             else:
                 return 'DIRECTORY ERROR'

         # DEIMOS
         if ('DEIMOS' in instrument or 'demios' in instrument):
             directory = base_directory / 'DEIMOS_DRP'
             level == None

             if (utdate == None):
                 message = 'searched all areas...'
                 num_keyword_files = search_all_num(directory, keyword)
             elif (not (directory / utdate).exists()):
                 message = 'DEIMOS not used that night'
             elif (letter == None):
                 num_keyword_files = search_all_num((directory / utdate / 'pypeit_files'), keyword)
             elif (letter is not None


         return jsonify({
             'instrument': instrument,
             "keyword": keyword,
             "message": message,
             "utdate": utdate,
             "num_keyword_files": num_keyword_files,
             "level": level
    })

      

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

@app.route("/koa/getNumLev0Files", methods=["GET"])
def get_num_lev0_files():
    return jsonify(do_api_call("get_num_lev0_files"))

@app.route("/koa/helloworld", methods=["GET"])
def get_helloworld():
    return "hello world"

@app.route("/koa/helloname", methods=["GET"])
def get_helloname():
    return do_api_call("get_helloname")

@app.route("/koa/getNumKeywordFiles", methods=["GET"])
def get_num_icube_files():
    return (do_api_call("get_num_keyword_files"))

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
        prinT("API definition not in the configuration file")
        config = False
    if not config:
        exit()

    host  = gethostname()
    port  = config[api]["port"]
    debug = config[api]["debug"]

    # Start the Flask server
    app.run(host=host, port=port, debug=debug)

