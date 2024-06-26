'''
class for KCWI instrument
child of Instr class
'''

from pathlib import Path
from instrument import Inst
from koa_functions import *
from astropy.io import fits



class KCWI(Inst):

    def __init__(self):
        name = 'KCWI'
        telnum = '2'
        super().__init__(name, telnum)

        self.drpdirectory = Path('/k2drpdata/KCWI_DRP')
        self.koadirectory = Path('/k2koadata/KCWI')

    def do_get_keyword_number_drp(self, instrument, keyword, utdate, level, color, letter):
        """
        Returns the number of files names with a matching keyword 
        (substring within the file name) for KCWI in drpdata

        Using pathlib to create directories using the '/'.
        Example: self.drpdirectory / utdate / level / 'blue'
        creates a path similar to k2drpdata/KCWI_DRP/20240606/lev0/blue
        that can then be searched or check its existence.

        Uses search_all_num defined in koa_functions.py to find the number of 
        files with a keyword in the file name. 

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :param color: color to be searched (for KCWI), optional
        :type color: str
        :param letter: letter to be searched, always None for KCWI
        :type letter: str
        :return: dictionary of all searched values
        :rtype: dict
        """

        # letter not used for KCWI    
        letter = None

        # standard values
        num_keyword_files = 0
        message = ''
        status = 'SUCCESS'

        # turn number into name of level directory for path
        if (level is not None):
            if '1' in level:
                level = "lev1"
            elif '2' in level:
                level = "lev2"
            elif '0' in level:
                level = 'lev0'

        # if given KCWI/utdate directory does not exist -> don't search
        if (not((self.drpdirectory / utdate).exists())):
            message = f"{instrument} NOT USED THAT NIGHT"
            status = 'UNSUCCESSFUL'

        # if no given level of data -> search all levels of data in
        # k2drpdata/KCWI_DRP/utdate
        elif (level == None):
            num_keyword_files = search_all_num((self.drpdirectory / utdate), keyword)
            color = ""
            message = 'COLOR DATA NOT USED'

        # there is a level but no existing directory -> no data exists
        elif (level is not None and not(self.drpdirectory / utdate / level).exists()):
            message = "NO DATA AT THAT LEVEL FOR GIVEN DATE"
            status = 'UNSUCCESSFUL'

        # given level but no color -> search all data in lev directory
        elif (level is not None and color == ""):
            num_keyword_files = search_all_num((self.drpdirectory / utdate / level), keyword)

        # search for blue and blue directory exists -> search
        elif(('BLUE' in color) and (self.drpdirectory / utdate / level / 'blue').exists()):
            num_keyword_files = search_all_num((self.drpdirectory / utdate / level / 'blue'), keyword)

        # search for red and red directory exists -> search
        elif(('RED' in color) and (self.drpdirectory / utdate / level / 'red').exists()):
            num_keyword_files = search_all_num((self.drpdirectory / utdate / level / 'red'), keyword)

        # search for red and red directory does not exist -> only blue that date
        elif((not(self.drpdirectory / utdate / level / 'blue').exists()) and ('RED' in color)):
            message = 'ONLY BLUE USED THAT NIGHT'
            status = 'UNSUCCESSFUL'

        # search for blue and blue directory does not exist -> blue WAS used that night -> search
        elif((not(self.drpdirectory / utdate / level / 'blue').exists()) and ('BLUE' in color)):
            num_keyword_files = search_all_num((self.drpdirectory / utdate / level), keyword)

        # catch all error
        else:
            raise ValueError("DIRECTORY ERROR order: INSTRUMENT / DATE / LEVEL / COLOR") 

        return ({
            "number_of_keyword_files" : num_keyword_files,
            "instrument"              : instrument,
            "utdate"                  : utdate,
            "keyword"                 : keyword,
            "level"                   : level,
            "color"                   : color,
            "letter"                  : letter,
            "message"                 : message,
            "status"                  : status
        })


    def do_get_image_type(self, utdate):
        """
        returns the image type of .fits files for a KCWI object.

        Using .rglob('') to recursively search any file in a given directory or
        sub directory that contains the substring in the file name or descriptor.
        Example: .rglob('*.fits'): finds every file with a .fits in it with anything 
        before it.

        Using pathlib to create directories using the '/'.
        Example: self.drpdirectory / utdate / level / 'blue'
        creates a path similar to k2drpdata/KCWI_DRP/20240606/lev0/blue
        that can then be searched or check its existence.

        :param utdate: date that should be searched
        :type utdate: str
        :return: dictionary of 
                type dict of form {'koaid' : 'image type'} both strs,
                message str and 
                status str
        :rtype: dict
        """
        
        # dict to store KOAIDS and corresponding .fits image type
        types = {}

        # standard return values
        message = ''
        status = 'SUCCESS'

        # if no directory with date exists -> kcwi was not used that night
        if (not(self.koadirectory / utdate).exists()):
            message = 'KCWI WAS NOT USED ON THAT DATE'
            status = 'UNSUCCESSFUL'

        # if the date exists but no lev0 directory exists -> no lev0 data for that day
        elif (not(self.koadirectory / utdate / 'lev0' ).exists()):
            message = 'NO LEV0 DATA FOR THAT GIVEN DAY'
            status = 'UNSUCCESSFUL'

        # if the directory exists for date and lev0 -> search that directory 
        elif ((self.koadirectory / utdate / 'lev0').exists()):

            # list to store all files with .fits in them
            fits_files = []

            # the directory to be searched
            directory = self.koadirectory / utdate / 'lev0'    

            # for every file in the directory -> search for .fits and .fits.gz 
            # and append them to the list
            for file in directory.rglob('*.fits'):
                fits_files.append(file)
            for file in directory.rglob('*.fits.gz'):
                fits_files.append(file)

            # open each file -> grab koaid and image type and put into dict
            for file in fits_files:
                with fits.open(directory / file) as f:
                    types[file] = f[0].header['KOAIMTYPE']

        return ({
            "types": types,
            "message": message,
            "status": status
        })

    
    def do_get_compare_keyword_koa_drp(self, keyword, utdate, level):
        """
        Returns the difference between files with a specific key word 
        for KCWI drp and koa data

        :param keyword: the keyword to search
        :type keyword: str
        :param utdate: specific date to search
        :type utdate: str
        :param level: level of data to search
        :type level: str
        :return: dictionary of values
        :rtype: dict
        """

        status = 'SUCCESS'

        # get the number of keywords for drpdata and koadata for same parameters
        drp_info = self.do_get_keyword_number_drp(self.name, keyword, utdate, level, color="",letter="")
        koa_info = self.do_get_keyword_number_koa(keyword, utdate, level)

        # extract the number of keyword files from the returned dict
        drp_num = drp_info['number_of_keyword_files']
        koa_num = koa_info['number_of_keyword_files']

        # extract the message 
        # to further explain why the difference exists
        drp_message = drp_info['message']
        koa_message = koa_info['message']

        # see if either call to drp or koa was unsuccsseful -> the comparison is unsuccessful
        drp_status = drp_info['status']
        koa_status = koa_info['status']

        if drp_status == 'UNSUCCESSFUL' or koa_status == 'UNSUCCESSFUL':
            status = 'UNSUCCESSFUL'

        # subtract and || to find the difference between the two
        difference = abs(drp_num - koa_num)

        return ({
            "keyword" : keyword,
            "utdate": utdate,
            "number_in_drp": drp_num,
            "drp_message": drp_message,
            "number_in_koa": koa_num,
            "koa_message": koa_message,
            "difference": difference,
            "status": status
        })


    def do_get_keyword_number_koa(self, keyword, utdate, level):
        """

        Returns the number of files with a matching keyword for koadata.

        Uses search_all_num defined in koa_functions.py to find the number of 
        files with a keyword in the file name.

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :return: integer of amount of matching file names and string message
        :rtype: int, str
        """

        # standard values
        num_keyword_files = 0
        message = ''
        status = 'SUCCESS'

        # turn number into name of level directory for path
        if (level is not None):
            if '1' in level:
                level = "lev1"
            elif '2' in level:
                level = "lev2"

        # if given date and is not used -> don't search
        if (utdate is not None and not((self.koadirectory / utdate).exists())):
            message = f"NO KOA DATA FOR THAT NIGHT FOR KCWI"
            status = 'UNSUCCESSFUL'

        # if no given level of data -> search all levels of data
        elif (level == None):
            num_keyword_files = search_all_num((self.koadirectory / utdate), keyword)

        # there is a level but no existing directory -> no data exists
        elif (level != "" and not(self.koadirectory / utdate / level).exists()):
            message = "NO DATA AT THAT LEVEL FOR GIVEN DATE"
            status = 'UNSUCCESSFUL'

        # all correct directory information for koa -> search
        elif ((self.koadirectory / utdate / level).exists()):
            num_keyword_files = search_all_num((self.koadirectory / utdate / level), keyword)

        # catch all error
        else:
            raise ValueError('DIRECTORY ERROR order: INSTRUMENT / DATE / LEVEL / COLOR')
        
        return ({
            "number_of_keyword_files" : num_keyword_files,
            "instrument"              : 'KCWI',
            "utdate"                  : utdate,
            "keyword"                 : keyword,
            "level"                   : level,
            "message"                 : message,
            "status"                  : status
        })






       




