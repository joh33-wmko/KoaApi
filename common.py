def verify_semester(semester):
    """
    Verifies that the semester contains 4 numbers followed by A/B.

    :param: semester: The semester
    :type: semester: string
    :return: True/False, input semester, status dict
    :rtype: bool, int, dict
    """

    output = {"status":"SUCCESS", "message":"", "details":""}

    if semester == None:
        return True, semester, output

    output["status"]   = "ERROR"
    output["message"]  = "INVALID_SEMESTER"
    output["semester"] = semester
    output["details"]  = "Semester must be YYYY[A,B]"

    size = len(semester)
    if size != 5:
        return False, semester, output
    else:
        if semester[-1:] not in ["A", "B"]:
            return False, semester, output
        else:
            try:
                year = int(semester[:-1])
            except:
                return False, semester, output

    output["status"]  = "SUCCESS"
    output["message"] = ""
    output["details"] = ""
    return True, semester, output