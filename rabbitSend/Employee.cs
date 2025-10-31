namespace RabbitSend.Classes
{
    public struct Employee
    {
        public int id { get; set; }
        public string name { get; set; }
    }

    public struct ReportRequest
    {
        public string ReportId { get; set; }
        public string ReportType { get; set; }
        public DateTime RequestedAt{ get; set; }

    }
}
