object ScalacOptions {

  private val strict: List[String] =
    List("-deprecation", "-Wunused:imports", "-Wvalue-discard", "-Wnonunit-statement", "-Werror")

  def forVersion(version: String): List[String] =
    if (version.startsWith("3")) strict
    else strict ++ List("-Ytasty-reader")
}
