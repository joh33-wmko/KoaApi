'''
General parent instrument class
'''

class Inst:

    def __init__(self, name, telnum):
        
        # name of the instrument
        self.name = name 

        # telecople number
        self.telnum = telnum

        # directories for drp and koa data
        self.drpdirectory = None
        self.koadirectory = None

    def do_get_keyword_number_drp(self, instrument, keyword, utdate, level, color, letter):
        """ 
        Returns the number of files with a matching keyword.

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :param color: color to be searched (for KCWI), optional
        :type color: str
        :param letter: letter to be searched (for DEIMOS), optional
        :type letter: str
        :raises NotImplementedError: if called by parent instrument class (not specific instrument)
        """
        raise NotImplementedError()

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
        :raises NonImplementedError
        """

        raise NotImplementedError()

    def get_imagetype(self, utdate):
        """
        returns the imgage type of .fits files for a KCWI object

        :param utdate: date that should be searched
        :type utdate: str
        :raises NonImplementedError
        """

        raise NotImplementedError()

    def do_get_keyword_number_koa(self, keyword, utdate, level):
        """

        Returns the number of files with a matching keyword for k2koadata

        :param keyword: keyword to be searched in file names
        :type keyword: str
        :param utdate: date to be searched, optional
        :type utdate: str
        :param level: level to be searched, optional
        :type level: str
        :raises NonImplementedError
        """

        raise NotImplementedError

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
        :raises NonImplementedError
        """

        raise NotImplementedError