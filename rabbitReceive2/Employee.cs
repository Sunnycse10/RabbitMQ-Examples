namespace rabbitReceive
{
    public record Employee(int id, string name);

     public struct ReportRequest
    {
        public string ReportId { get; set; }
        public string ReportType { get; set; }
        public DateTime RequestedAt{ get; set; }

    }


}