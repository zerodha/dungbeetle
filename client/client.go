package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/kalbhor/tasqueue/v2"
	"github.com/zerodha/dungbeetle/v2/models"
)

const (
	// %s = taskName
	uriPostJob = "/tasks/%s/jobs"

	// %s = jobID
	uriCancelJob = "/jobs/%s"

	// %s = jobID
	uriDeleteJob = "/jobs/%s"

	// %s = groupID
	uriDeleteGroupJob = "/groups/%s"

	// %s = jobID
	uriGetJobStatus = "/jobs/%s"

	// %s = queue
	uriGetPendingJobs = "/jobs/queue/%s"

	uriPostJobGroup = "/groups"

	// %s = group
	uriGetGroupStatus = "/groups/%s"
)

type httpResp struct {
	Body     []byte
	Response *http.Response
}

// Opt represents the options required to initialize Client.
type Opt struct {
	RootURL    string
	HTTPClient *http.Client
	Logger     *slog.Logger
}

// Client represents the SQL Jobber API client.
type Client struct {
	o *Opt
}

// New returns a new instance of Client.
func New(o *Opt) *Client {
	return &Client{
		o: o,
	}
}

// PostJob posts a new job.
func (c *Client) PostJob(j models.JobReq) (models.JobResp, error) {
	var out models.JobResp
	err := c.doHTTPReq(http.MethodPost,
		fmt.Sprintf(uriPostJob, j.TaskName), j, nil, &out)
	return out, err
}

// GetJobStatus fetches the status of a job.
func (c *Client) GetJobStatus(jobID string) (models.JobStatusResp, error) {
	var out models.JobStatusResp
	err := c.doHTTPReq(http.MethodGet,
		fmt.Sprintf(uriGetJobStatus, jobID), nil, nil, &out)
	return out, err
}

// DeleteJob sends a request to delete a job.
func (c *Client) DeleteJob(jobID string, purge bool) error {
	params := url.Values{}
	params.Set("purge", strconv.FormatBool(purge))
	return c.doHTTPReq(http.MethodDelete,
		fmt.Sprintf(uriDeleteJob, jobID), params, nil, nil)
}

// DeleteGroupJob deletes group job and its child jobs.
func (c *Client) DeleteGroupJob(jobID string, purge bool) error {
	// Query params
	params := url.Values{}
	params.Set("purge", strconv.FormatBool(purge))
	return c.doHTTPReq(http.MethodDelete,
		fmt.Sprintf(uriDeleteGroupJob, jobID), params, nil, nil)
}

// GetPendingJobs fetches the list of pending jobs.
func (c *Client) GetPendingJobs(queue string) ([]tasqueue.JobMessage, error) {
	var out []tasqueue.JobMessage
	err := c.doHTTPReq(http.MethodGet,
		fmt.Sprintf(uriGetPendingJobs, queue), nil, nil, &out)
	return out, err
}

// PostJobGroup posts multiple jobs under a group.
func (c *Client) PostJobGroup(jobs models.GroupReq) (models.GroupResp, error) {
	var out models.GroupResp
	err := c.doHTTPReq(http.MethodPost, uriPostJobGroup, jobs, nil, &out)
	return out, err
}

// GetGroupStatus fetches the status of a group of job.
func (c *Client) GetGroupStatus(groupID string) (models.GroupStatusResp, error) {
	var out models.GroupStatusResp
	err := c.doHTTPReq(http.MethodGet,
		fmt.Sprintf(uriGetGroupStatus, groupID), nil, nil, &out)
	return out, err
}

// doHTTPReq makes an HTTP request with the given params and on success, unmarshals
// the JSON response from the DungBeetle upstream (the .data field in the response JSON)
// into the container obj.
// reqBody can be an arbitrary struct or map for POST requests that'll be
// marshalled as JSON and posted. For GET queries, it should be query params
// encoded as string.
func (c *Client) doHTTPReq(method, rURI string, reqBody interface{}, headers http.Header, obj interface{}) error {
	var (
		err      error
		postBody io.Reader
	)

	// Encode POST / PUT params.
	if reqBody != nil && method == http.MethodPost || method == http.MethodPut {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("error marshalling request body: %v", err)
		}
		postBody = bytes.NewReader(b)
	}

	req, err := http.NewRequest(method, c.o.RootURL+rURI, postBody)
	if err != nil {
		return fmt.Errorf("request preparation failed: %v", err)
	}

	if headers != nil {
		req.Header = headers
	}

	// If a content-type isn't set, set the default one.
	if req.Header.Get("Content-Type") == "" {
		if method == http.MethodPost || method == http.MethodPut {
			req.Header.Add("Content-Type", "application/json")
		}
	}

	// If the request method is GET or DELETE, add the params as QueryString.
	if reqBody != nil && method == http.MethodGet || method == http.MethodDelete {
		s, ok := reqBody.(url.Values)
		if !ok {
			return fmt.Errorf("error converting params: %v", ok)
		}
		req.URL.RawQuery = s.Encode()
	}

	r, err := c.o.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("request failed: %v", err)
	}
	defer func() {
		// Drain and close the body to let the Transport reuse the connection
		io.Copy(io.Discard, r.Body)
		r.Body.Close()
	}()

	body, err := io.ReadAll(r.Body)
	if err != nil {
		return fmt.Errorf("error reading response: %v", err)
	}

	// A non-200 response is reported before the body is decoded into obj. A proxy
	// or gateway in front of DungBeetle answers with HTML or plain text, and
	// "invalid character '<' looking for beginning of value" hides the status the
	// caller actually needs.
	if r.StatusCode != http.StatusOK {
		var resp models.HTTPResp
		if err := json.Unmarshal(body, &resp); err == nil && resp.Message != "" {
			return fmt.Errorf("%d: %s", r.StatusCode, resp.Message)
		}

		snippet := strings.TrimSpace(string(body))
		if len(snippet) > 200 {
			snippet = snippet[:200] + "..."
		}
		if snippet != "" {
			return fmt.Errorf("%d %s: %s", r.StatusCode, http.StatusText(r.StatusCode), snippet)
		}

		return fmt.Errorf("%d %s", r.StatusCode, http.StatusText(r.StatusCode))
	}

	// Unmarshal the JSON body into the given container.
	var resp models.HTTPResp
	resp.Data = obj
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("error unmarshaling JSON response: %v", err)
	}

	return nil
}
